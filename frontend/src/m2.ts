import axios from "axios";
import { authenticated } from "./session";

export const m2Http = authenticated(axios.create({
  baseURL: import.meta.env.VITE_M2_API_BASE_URL || "/api",
  timeout: 15000,
}));

export async function request<T>(
  method: "get" | "post",
  path: string,
  data?: unknown,
  signal?: AbortSignal,
  timeout?: number,
): Promise<T> {
  return (
    await m2Http.request<T>({
      method,
      url: path,
      ...(method === "get" ? { params: data } : { data }),
      signal,
      timeout,
    })
  ).data;
}
