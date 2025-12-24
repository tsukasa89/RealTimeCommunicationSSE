import http from "k6/http";
import { sleep } from "k6";

export let options = {
  vus: 900,
  duration: "5m",
};

export default function () {
  http.get("http://localhost:8080/sse/connect?userId=test", {
    headers: { Accept: "text/event-stream" },
    timeout: "10m",
  });

  sleep(300);
}
