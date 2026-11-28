import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { ChevronDown, Plus, Minus, RotateCcw } from "lucide-react";
import { Analysis, type View } from "./Analysis";
import {
  type Cluster,
  type Preview,
  type Selection,
  number,
  request,
  shortId,
} from "./data";
const maxThreshold = 2147483647;
const statusText: Record<string, string> = {
  queued: "Queued",
  scanning: "Verifying",
  sampled: "Sampled",
  unavailable: "Unavailable",
};
const unmeasured = (
  <>
    <span aria-hidden="true">—</span>
    <span className="sr-only">Not measured yet</span>
  </>
);
export function Sandbox() {
  const query = useQuery({
    queryKey: ["clusters"],
    queryFn: ({ signal }) =>
      request<{ clusters: Cluster[] }>("/api/trifolium/clusters", signal),
  });
  const [selected, setSelected] = useState("");
  const clusters = query.data?.clusters ?? [];
  const cluster = clusters.find((c) => c.id === selected) ?? clusters[0];
  return (
    <>
      <h1>Cluster sandbox</h1>
      {cluster ? (
        <Editor
          key={cluster.id}
          cluster={cluster}
          clusters={clusters}
          onSelect={setSelected}
        />
      ) : (
        <section className="panel" role="status">
          <h2>
            {query.isPending
              ? "Loading clusters…"
              : query.isError
                ? "Trifolium is unavailable"
                : "No clusters configured"}
          </h2>
          {query.isError && (
            <>
              <p>{query.error.message}</p>
              <button className="btn" onClick={() => query.refetch()}>
                Try again
              </button>
            </>
          )}
        </section>
      )}
    </>
  );
}
function Editor({
  cluster,
  clusters,
  onSelect,
}: {
  cluster: Cluster;
  clusters: Cluster[];
  onSelect: (id: string) => void;
}) {
  const labelsQuery = useQuery({
    queryKey: ["target-labels"],
    staleTime: 600000,
    queryFn: ({ signal }) =>
      request<{ labels: Record<string, string> }>(
        "/api/trifolium/target-labels",
        signal,
      ),
  });
  const labels = labelsQuery.data?.labels ?? {};
  const base = {
    cluster: cluster.id,
    targets: cluster.targets,
    threshold: cluster.threshold,
  };
  const [targets, setTargets] = useState(cluster.targets);
  const [threshold, setThreshold] = useState(cluster.threshold);
  const [targetInput, setTargetInput] = useState("");
  const [extras, setExtras] = useState<string[]>([]);
  // A phone shows the results sooner with the target list closed.
  const [showTargets, setShowTargets] = useState(
    () => window.matchMedia("(min-width: 801px)").matches,
  );
  const [inspection, setInspection] = useState<"add" | "remove" | null>(null);
  // Kept here so the chosen chart survives a preview run.
  const [view, setView] = useState<View>("Breadth");
  const [applied, setApplied] = useState<Selection>(base);
  const dataQuery = useQuery({
    queryKey: ["preview", applied],
    queryFn: ({ signal }) =>
      request<Preview>("/api/trifolium/preview", signal, applied),
    staleTime: 30000,
    refetchInterval: (query) =>
      query.state.data?.targets.some(
        (t) => t.status === "queued" || t.status === "scanning",
      )
        ? 10000
        : false,
  });
  const data = dataQuery.data;
  const isUnmeasured =
    !!data?.partial &&
    data.targets.length > 0 &&
    data.targets.every((t) => !t.known);
  const needsStatus = (t: Preview["targets"][number]) =>
    !t.known || (t.status !== "tracked" && t.status !== "complete");
  const sameTargets = (a: string[], b: string[]) =>
    a.length === b.length && a.every((t) => b.includes(t));
  const hasEdits =
    threshold !== applied.threshold || !sameTargets(targets, applied.targets);
  const isLive =
    !hasEdits &&
    extras.length === 0 &&
    applied.threshold === cluster.threshold &&
    sameTargets(applied.targets, cluster.targets);
  const choices = [...cluster.targets, ...extras];
  function toggle(target: string) {
    setTargets((old) =>
      old.includes(target) ? old.filter((t) => t !== target) : [...old, target],
    );
  }
  function addTarget() {
    const target = targetInput.trim().replace(/^@/, "");
    if (!target) return;
    if (!cluster.targets.includes(target) && !extras.includes(target))
      setExtras([...extras, target]);
    if (!targets.includes(target)) setTargets([...targets, target]);
    setTargetInput("");
  }
  function reset() {
    setExtras([]);
    setTargets(cluster.targets);
    setThreshold(cluster.threshold);
    setTargetInput("");
    setApplied(base);
  }
  const change = (kind: "add" | "remove", count: number) => {
    const sign = count === 0 ? "" : kind === "add" ? "+" : "−";
    return (
      <button
        className={"stat " + kind}
        disabled={isUnmeasured || count === 0}
        aria-expanded={inspection === kind && count > 0}
        onClick={() => setInspection(inspection === kind ? null : kind)}
      >
        <span>
          {kind === "add" ? "Would join" : "Would leave"}
          <ChevronDown size={14} />
        </span>
        <strong>{isUnmeasured ? unmeasured : sign + number(count)}</strong>
      </button>
    );
  };
  const inspected =
    data && inspection
      ? inspection === "add"
        ? { count: data.wouldJoin, sample: data.wouldJoinSample ?? [] }
        : { count: data.wouldLeave, sample: data.wouldLeaveSample ?? [] }
      : null;
  return (
    <div className="sandbox">
      <aside className="panel controls" aria-label="Preview settings">
        <label className="field">
          Cluster
          <select value={cluster.id} onChange={(e) => onSelect(e.target.value)}>
            {clusters.map((c) => (
              <option key={c.id}>{c.id}</option>
            ))}
          </select>
        </label>
        <div>
          <div className="field">
            <label htmlFor="threshold">Follow threshold</label>
            <div className="stepper">
              <button
                aria-label="Decrease threshold"
                disabled={threshold <= 1}
                onClick={() => setThreshold(threshold - 1)}
              >
                <Minus size={15} />
              </button>
              <input
                id="threshold"
                type="number"
                min={1}
                max={maxThreshold}
                aria-describedby="threshold-hint"
                value={threshold}
                onChange={(e) =>
                  setThreshold(
                    Math.min(
                      maxThreshold,
                      Math.max(1, Math.trunc(Number(e.target.value) || 1)),
                    ),
                  )
                }
              />
              <button
                aria-label="Increase threshold"
                disabled={threshold >= maxThreshold}
                onClick={() => setThreshold(threshold + 1)}
              >
                <Plus size={15} />
              </button>
            </div>
          </div>
          <p className="hint" id="threshold-hint">
            An account qualifies when it follows at least this many selected
            targets.
          </p>
        </div>
        <details
          className="targets"
          open={showTargets}
          onToggle={(e) => setShowTargets(e.currentTarget.open)}
        >
          <summary>
            Watched targets
            <span>
              {targets.length} of {choices.length} selected
              <ChevronDown size={14} />
            </span>
          </summary>
          <div className="target-list">
            {choices.map((t) => (
              <label key={t} title={t}>
                <input
                  type="checkbox"
                  checked={targets.includes(t)}
                  onChange={() => toggle(t)}
                />
                <span>{labels[t] ?? shortId(t)}</span>
              </label>
            ))}
          </div>
          <form
            className="add-target"
            onSubmit={(e) => {
              e.preventDefault();
              addTarget();
            }}
          >
            <input
              aria-label="Target handle or DID"
              placeholder="Add a handle or DID"
              value={targetInput}
              onChange={(e) => setTargetInput(e.target.value)}
            />
            <button aria-label="Add target" disabled={!targetInput.trim()}>
              <Plus size={17} />
            </button>
          </form>
        </details>
        <div className="actions">
          <button
            className="primary"
            disabled={dataQuery.isFetching && !hasEdits}
            onClick={() => {
              if (hasEdits)
                setApplied({ cluster: cluster.id, targets, threshold });
              else dataQuery.refetch();
            }}
          >
            Run preview
          </button>
          <button className="reset" disabled={isLive} onClick={reset}>
            <RotateCcw size={13} />
            Reset to live settings
          </button>
          <p className="hint">Previews leave the published list unchanged.</p>
        </div>
      </aside>
      <section className="results" aria-label="Preview results">
        {hasEdits && (
          <p className="notice">Run the preview to see your changes.</p>
        )}
        {dataQuery.isError && (
          <p role="alert" className="notice">
            Preview unavailable. {dataQuery.error.message}
          </p>
        )}
        {!data && dataQuery.isFetching && (
          <p role="status">Calculating preview…</p>
        )}
        {data && (
          <>
            {data.partial && (
              <p className="notice">
                Partial coverage. Counts may change as Trifolium verifies
                targets.
              </p>
            )}
            <div>
              <div className="stats">
                <div className="stat">
                  <span>Qualifies now</span>
                  <strong>{number(data.eligible)}</strong>
                </div>
                <div className="stat">
                  <span>Would qualify</span>
                  <strong>
                    {isUnmeasured ? unmeasured : number(data.projected)}
                  </strong>
                </div>
                {change("add", data.wouldJoin)}
                {change("remove", data.wouldLeave)}
              </div>
              <p className="meta">
                <span>
                  On list now <b>{number(data.published)}</b>
                </span>
                <span>
                  Threshold <b>{applied.threshold}</b>
                </span>
                <time dateTime={data.asOf}>
                  As of{" "}
                  {new Date(data.asOf).toLocaleTimeString([], {
                    hour: "2-digit",
                    minute: "2-digit",
                  })}
                </time>
                {dataQuery.isFetching && (
                  <span role="status">Calculating preview…</span>
                )}
              </p>
            </div>
            {inspected && inspected.count > 0 && (
              <section className="panel">
                <h2>{inspection === "add" ? "Would join" : "Would leave"}</h2>
                <p className="hint">
                  Showing {number(inspected.sample.length)} of{" "}
                  {number(inspected.count)} accounts.
                </p>
                <div className="rows">
                  {inspected.sample.map((did) => (
                    <a
                      key={did}
                      className="row"
                      href={
                        "https://bsky.app/profile/" + encodeURIComponent(did)
                      }
                      target="_blank"
                      rel="noreferrer"
                    >
                      {labels[did] ?? did}
                    </a>
                  ))}
                </div>
              </section>
            )}
            <Analysis
              labels={labels}
              data={data}
              threshold={applied.threshold}
              view={view}
              onView={setView}
            />
            {data.targets.some(needsStatus) && (
              <section className="panel">
                <h2>Target verification</h2>
                <div className="rows">
                  {data.targets.filter(needsStatus).map((t) => (
                    <div key={t.did} className="row">
                      {labels[t.did] ?? t.did}
                      <b>{statusText[t.status] ?? "Not checked yet"}</b>
                    </div>
                  ))}
                </div>
              </section>
            )}
            <p className="hint">
              The list excludes its owner and anyone the owner follows. An
              account’s follow only counts if it hasn’t blocked that target.
            </p>
          </>
        )}
      </section>
    </div>
  );
}
