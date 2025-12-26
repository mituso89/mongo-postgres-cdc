import http from "k6/http";
import { check, sleep } from "k6";

export const options = {
  scenarios: {
    constant_rate: {
      executor: "constant-arrival-rate",
      rate: 1000,
      timeUnit: "1s",
      duration: "30s",
      preAllocatedVUs: 100,
      maxVUs: 500,
    },
  },
};

export default function () {
  const id = Math.floor(Math.random() * 200000).toString();

  const payload = JSON.stringify({
    _id: id,
    amount: Math.random() * 1000,
    currency: "USD",
    status: "PAID",
    updatedAt: new Date().toISOString(),
  });

  const res = http.post("http://writer:3000/write", payload, {
    headers: { "Content-Type": "application/json" },
  });

  check(res, { "status is 200": (r) => r.status === 200 });
}
