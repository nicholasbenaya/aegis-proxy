import http from "k6/http";
import { check } from "k6";

const TARGET_URL = __ENV.TARGET_URL || "http://aegis-proxy-bench:8080/api/v1/ping";

export const options = {
  vus: 50,
  duration: "15s",
};

export default function () {
  const res = http.get(TARGET_URL, {
    headers: { "x-api-key": "bench-client" },
  });
  check(res, {
    "status is 200": (r) => r.status === 200,
  });
}
