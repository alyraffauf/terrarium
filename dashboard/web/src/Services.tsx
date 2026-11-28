import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Chart } from "./Chart";
import { request, type Service, type History, compact, number } from "./data";
const unitNames: Record<string, string> = {
  "accounts/min": "Accounts per minute",
  accounts: "Accounts",
};
export function Services({ services }: { services: Service[] }) {
  const [selected, setSelected] = useState("");
  const [metric, setMetric] = useState("");
  const [range, setRange] = useState("6h");
  const service =
    services.find((s) => s.name === selected) ??
    services.find((s) => s.configured) ??
    services[0];
  const history = useQuery({
    queryKey: ["history", service?.name, range, metric],
    enabled: !!service?.configured,
    queryFn: ({ signal }) =>
      request<History>(
        "/api/history?" +
          new URLSearchParams({
            service: service.name,
            range,
            ...(metric ? { metric } : {}),
          }),
        signal,
      ),
    refetchInterval: 60000,
  });
  const [search, setSearch] = useState("");
  const series = history.data?.series.filter((s) => s.points.length) ?? [];
  const historyError = history.error?.message ?? history.data?.error;
  const metrics = service?.metrics ?? [];
  const matches = metrics.filter((m) =>
    (m.name + JSON.stringify(m.labels))
      .toLowerCase()
      .includes(search.toLowerCase()),
  );
  return (
    <>
      <h1>Service progress</h1>
      <div className="service-grid">
        {services.map((s) => {
          const state = !s.configured
            ? { text: "Unconfigured", dot: "off" }
            : s.healthy
              ? { text: "Connected", dot: "ok" }
              : { text: "Unavailable", dot: "down" };
          return (
            <button
              key={s.name}
              onClick={() => {
                setSelected(s.name);
                setMetric("");
              }}
              aria-pressed={service?.name === s.name}
              className="service-card"
            >
              <strong>{s.name}</strong>
              <span>
                <i className={"dot " + state.dot} />
                {state.text}
              </span>
            </button>
          );
        })}
      </div>
      {service && !service.configured && (
        <section className="panel">
          <h2>
            <span className="name">{service.name}</span> is not configured
          </h2>
          <p className="hint">
            The dashboard has no metrics URL for this service, so it has no
            history or metrics to show.
          </p>
        </section>
      )}
      {service?.configured && (
        <>
          <section className="panel">
            <div className="section-heading">
              <h2>
                <span className="name">{service.name}</span> activity
              </h2>
              <div className="filters">
                <select
                  value={metric}
                  aria-label="History metric"
                  onChange={(e) => setMetric(e.target.value)}
                >
                  <option value="">List activity</option>
                  {[...new Set(metrics.map((m) => m.name))]
                    .sort()
                    .map((name) => (
                      <option key={name}>{name}</option>
                    ))}
                </select>
                <select
                  aria-label="Time range"
                  value={range}
                  onChange={(e) => setRange(e.target.value)}
                >
                  {["1h", "6h", "24h"].map((r) => (
                    <option key={r}>{r}</option>
                  ))}
                </select>
              </div>
            </div>
            {service.error && <p className="notice">{service.error}</p>}
            {history.isFetching && !history.data && <p>Loading history…</p>}
            {historyError && <p className="notice">{historyError}</p>}
            {[...new Set(series.map((s) => s.unit))].map((unit) => (
              <div key={unit} className="history-chart">
                <h3>{unitNames[unit] ?? unit}</h3>
                <Chart
                  height={215}
                  label={`${unitNames[unit] ?? unit} over the last ${range}`}
                  option={{
                    grid: { top: 36 },
                    legend: { top: 0, left: 0, itemGap: 16 },
                    tooltip: { trigger: "axis" },
                    xAxis: { type: "time" },
                    yAxis: { type: "value", axisLabel: { formatter: compact } },
                    series: series
                      .filter((s) => s.unit === unit)
                      .map((s) => ({
                        name: s.name,
                        type: "line",
                        showSymbol: false,
                        data: s.points.map(([seconds, v]) => [
                          seconds * 1000,
                          v,
                        ]),
                      })),
                  }}
                />
              </div>
            ))}
            {!history.isFetching && !historyError && series.length === 0 && (
              <p className="notice">No samples for this time range.</p>
            )}
          </section>
          {(service.healthy || metrics.length > 0) && (
            <section className="panel">
              <div className="section-heading">
                <h2>Current metrics</h2>
                <input
                  type="search"
                  placeholder="Filter metrics"
                  aria-label="Filter metrics"
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                />
              </div>
              {matches.length === 0 && (
                <p className="hint">
                  {metrics.length === 0
                    ? "This service reports no metrics."
                    : "No metrics match this filter."}
                </p>
              )}
              <div className="rows tall">
                {matches.map((m, i) => (
                  <div key={m.name + i} className="row">
                    <span>
                      {m.name}
                      <small>
                        {Object.entries(m.labels ?? {})
                          .map(([k, v]) => k + "=" + v)
                          .join(" · ")}
                      </small>
                    </span>
                    <b>{number(m.value)}</b>
                  </div>
                ))}
              </div>
            </section>
          )}
        </>
      )}
    </>
  );
}
