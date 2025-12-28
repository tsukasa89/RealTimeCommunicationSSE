// SSE + Redis 統合シナリオ

import http from "k6/http";
import { sleep } from "k6";

export let options = {
  scenarios: {
    sse: {
      executor: "ramping-vus",
      exec: "sse",
      startVUs: 0,
      stages: [
        { duration: "2m", target: 500 },
        { duration: "3m", target: 1000 },
        { duration: "2m", target: 0 },
      ],
    },
    publish: {
      executor: "constant-vus",
      exec: "publish",
      vus: 100,
      duration: "7m",
      startTime: "30s",
    },
  },
};

export function sse() {
  const userId = `user-${__VU}`;
  http.get(`http://localhost:8080/sse/connect?userId=${userId}`, {
    headers: { Accept: "text/event-stream" },
    timeout: "10m",
  });
  sleep(300);
}

export function publish() {
  const payload = {
    userId: `user-${Math.floor(Math.random() * 1000)}`,
    message: "hello from k6",
  };

  http.post("http://localhost:8080/sse/notify", JSON.stringify(payload), {
    headers: {
      "Content-Type": "application/json",
    },
    timeout: "5s",
  });

  sleep(0.05);
}
