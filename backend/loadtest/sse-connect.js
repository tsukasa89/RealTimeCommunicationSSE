// 接続負荷テスト

import http from "k6/http";
import { sleep, check } from "k6";

export let options = {
  scenarios: {
    sse_connections: {
      executor: "ramping-vus",
      startVUs: 0,
      stages: [
        { duration: "1m", target: 100 }, // 徐々に接続
        { duration: "1m", target: 300 },
        { duration: "1m", target: 500 },
        { duration: "1m", target: 800 },
        { duration: "1m", target: 1000 }, // 最大同時接続
        { duration: "1m", target: 0 }, // 切断 → cleanup 検証
      ],
      gracefulRampDown: "30s",
    },
  },
};

export default function () {
  const userId = `user-${__VU}`; // VUごとに別userId

  const res = http.get(`http://localhost:8080/sse/connect?userId=${userId}`, {
    headers: { Accept: "text/event-stream" },
    timeout: "10m",
  });

  check(res, {
    "SSE connected": (r) => r && r.status === 200,
  });

  // SSE 接続維持
  sleep(300);
}
