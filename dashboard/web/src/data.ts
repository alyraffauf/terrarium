export type Cluster = {
  id: string;
  list: string;
  threshold: number;
  targets: string[];
};
export type Selection = {
  cluster: string;
  targets: string[];
  threshold: number;
};
export type Target = {
  did: string;
  observed: number;
  known: boolean;
  status: string;
  marginal: number;
};
export type Preview = {
  asOf: string;
  eligible: number;
  projected: number;
  published: number;
  wouldJoin: number;
  wouldLeave: number;
  wouldJoinSample: string[];
  wouldLeaveSample: string[];
  partial: boolean;
  targets: Target[];
  breadth: { count: number; accounts: number }[];
  pairs: { a: string; b: string; shared: number }[];
  combinations: { targets: string[]; accounts: number }[];
};
export type Service = {
  name: string;
  configured: boolean;
  healthy: boolean;
  error?: string;
  metrics: { name: string; value: number; labels: Record<string, string> }[];
};
export type History = {
  series: { name: string; unit: string; points: [number, number][] }[];
  error?: string;
};
export const number = (value: number) => value.toLocaleString();
const compactFormat = new Intl.NumberFormat(undefined, {
  notation: "compact",
  maximumFractionDigits: 1,
});
export const compact = (value: number) => compactFormat.format(value);
export function shortId(id: string) {
  return id.startsWith("did:") && id.length > 19
    ? id.slice(0, 8) + "…" + id.slice(-7)
    : id;
}
export async function request<T>(
  path: string,
  signal: AbortSignal,
  body?: unknown,
): Promise<T> {
  const response = await fetch(
    path,
    body === undefined
      ? { signal }
      : {
          signal,
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        },
  );
  if (!response.ok) {
    let message = response.statusText;
    const details = await response.text();
    try {
      const parsed = JSON.parse(details);
      if (typeof parsed.error === "string") message = parsed.error;
    } catch {
      if (details && !details.trimStart().startsWith("<")) message = details;
    }
    throw new Error(message.slice(0, 400) || "Request failed");
  }
  return response.json();
}
