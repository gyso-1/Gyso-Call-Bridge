import http from "http";
import { WebSocketServer, WebSocket } from "ws";

const PORT = process.env.PORT || 10000;
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const OPENAI_REALTIME_MODEL =
  process.env.OPENAI_REALTIME_MODEL || "gpt-4o-realtime-preview";

// Simple HTTP server (for Twilio webhook)
const server = http.createServer(async (req, res) => {
  if (req.method === "POST" && req.url === "/twilio-voice") {
    // Twilio will POST here when a call comes in.
    // We respond with TwiML that tells Twilio to open a media stream to this same service.
    const host = req.headers["host"]; // e.g. your-app.onrender.com

    const twiml = `
      <Response>
        <Say>Connecting you to our virtual assistant.</Say>
        <Connect>
          <Stream url="wss://${host}/twilio-media-stream" />
        </Connect>
      </Response>
    `.trim();

    res.writeHead(200, { "Content-Type": "text/xml" });
    res.end(twiml);
    return;
  }

  // Health check / debug
  if (req.method === "GET" && req.url === "/") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("GYSO voice bridge is running");
    return;
  }

  res.writeHead(404);
  res.end("Not found");
});

// WebSocket server for Twilio Media Streams
const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  if (req.url === "/twilio-media-stream") {
    wss.handleUpgrade(req, socket, head, (ws) => {
      handleTwilioStream(ws).catch((err) => {
        console.error("[AgentStream] fatal error in handler:", err);
        try {
          ws.close(1011, "Internal error");
        } catch (e) {}
      });
    });
  } else {
    socket.destroy();
  }
});

server.listen(PORT, () => {
  console.log(`GYSO voice bridge listening on port ${PORT}`);
});

async function handleTwilioStream(twilioWs) {
  console.log("[AgentStream] Twilio WS connected");

  if (!OPENAI_API_KEY) {
    console.error("[AgentStream] Missing OPENAI_API_KEY");
    twilioWs.close(1011, "Server misconfigured");
    return;
  }

  const model = OPENAI_REALTIME_MODEL;
  const openaiUrl = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(
    model
  )}`;

  const openaiWs = new WebSocket(openaiUrl, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  let streamSid = null;
  let openaiReady = false;

  openaiWs.on("open", () => {
    console.log("[OpenAI WS] connected to model:", model);

    const sessionUpdate = {
      type: "session.update",
      session: {
        instructions:
          "You are the GYSO Call virtual assistant for Peter. " +
          "You speak natural Australian English, friendly and concise. " +
          "You answer the phone with: 'Hi, you’ve reached GYSO Call. How can I help you today?'. " +
          "You can answer questions, take messages, and offer to forward details to Peter. " +
          "Keep answers short unless the caller asks for more detail.",
        voice: "alloy",
        input_audio_format: "g711_ulaw",
        output_audio_format: "g711_ulaw",
        modalities: ["audio", "text"],
        turn_detection: {
          type: "server_vad",
        },
      },
    };

    try {
      openaiWs.send(JSON.stringify(sessionUpdate));
      openaiReady = true;
      console.log("[OpenAI WS] session.update sent");
    } catch (err) {
      console.error("[OpenAI WS] failed to send session.update:", err);
    }
  });

  openaiWs.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch (err) {
      console.error("[OpenAI WS] JSON parse error:", err);
      return;
    }

    const type = msg.type;

    if (type && type !== "response.audio.delta") {
      console.log("[OpenAI WS] event:", type);
    }

    if (type === "response.audio.delta") {
      const audioB64 = msg.delta?.audio;
      if (!audioB64 || !streamSid) return;

      const twilioMediaEvent = {
        event: "media",
        streamSid,
        media: { payload: audioB64 },
      };

      try {
        twilioWs.send(JSON.stringify(twilioMediaEvent));
      } catch (err) {
        console.error("[AgentStream] failed to send audio to Twilio:", err);
      }
    }
  });

  openaiWs.on("error", (err) => {
    console.error("[OpenAI WS] error:", err);
  });

  openaiWs.on("close", (code, reason) => {
    console.log("[OpenAI WS] closed:", code, reason?.toString() || "");
    try {
      if (twilioWs.readyState === WebSocket.OPEN) {
        twilioWs.close(1011, "OpenAI closed");
      }
    } catch (err) {
      console.error("[AgentStream] error closing Twilio after OpenAI close:", err);
    }
  });

  twilioWs.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch (err) {
      console.error("[AgentStream] failed to parse Twilio message:", err);
      return;
    }

    const eventType = msg.event;

    if (eventType === "start") {
      streamSid = msg.streamSid || msg.start?.streamSid || null;
      console.log("[Twilio WS] stream started:", streamSid);

      // Ask the assistant to start the greeting
      if (openaiReady) {
        try {
          openaiWs.send(
            JSON.stringify({
              type: "response.create",
              response: {
                instructions:
                  "Begin the call greeting and then wait for the caller.",
              },
            })
          );
        } catch (err) {
          console.error(
            "[OpenAI WS] failed to send initial response.create:",
            err
          );
        }
      }
    } else if (eventType === "media") {
      if (!openaiReady) return;
      const payloadB64 = msg.media?.payload;
      if (!payloadB64) return;

      const appendEvent = {
        type: "input_audio_buffer.append",
        audio: payloadB64,
      };

      try {
        openaiWs.send(JSON.stringify(appendEvent));
      } catch (err) {
        console.error(
          "[OpenAI WS] failed to send input_audio_buffer.append:",
          err
        );
      }
    } else if (eventType === "stop") {
      console.log("[Twilio WS] stream stopped:", streamSid);
      try {
        if (openaiWs.readyState === WebSocket.OPEN) {
          openaiWs.close(1000, "Twilio stream stopped");
        }
      } catch (err) {
        console.error("[AgentStream] error closing OpenAI on stop:", err);
      }
      try {
        twilioWs.close(1000, "Stream complete");
      } catch (err) {
        console.error("[AgentStream] error closing Twilio on stop:", err);
      }
    } else {
      console.log("[Twilio WS] other event:", eventType);
    }
  });

  twilioWs.on("close", (code, reason) => {
    console.log("[AgentStream] Twilio WS closed:", code, reason?.toString() || "");
    try {
      if (openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.close(1000, "Twilio closed");
      }
    } catch (err) {
      console.error(
        "[AgentStream] error closing OpenAI after Twilio close:",
        err
      );
    }
  });

  twilioWs.on("error", (err) => {
    console.error("[AgentStream] Twilio WS error:", err);
    try {
      if (openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.close(1011, "Twilio error");
      }
    } catch (e2) {
      console.error("[AgentStream] additional error closing OpenAI:", e2);
    }
  });
}
