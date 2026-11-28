import { useState } from "react";
import { Chart, type Option } from "./Chart";
import { compact, number, shortId, type Preview } from "./data";
const views = ["Breadth", "Overlap", "Duplication", "Network"] as const;
export type View = (typeof views)[number];
const green = "#3157ba",
  sage = "#7088ad",
  pale = "#bbc2cd";
const countAxis = {
  type: "value",
  minInterval: 1,
  axisLabel: { formatter: compact },
};
/** Target names are long, so narrow charts truncate them sooner. */
const nameLabel = (narrow: boolean) => ({
  width: narrow ? 116 : 180,
  overflow: "truncate",
});
const pageSize = 25;
const coarsePointer = window.matchMedia("(pointer: coarse)").matches;
export function Analysis({
  data,
  threshold,
  labels,
  view,
  onView,
}: {
  data: Preview;
  threshold: number;
  labels: Record<string, string>;
  view: View;
  onView: (view: View) => void;
}) {
  const targetName = (id: string) => labels[id] ?? shortId(id);
  const [mode, setMode] = useState("count");
  const [combinationPage, setCombinationPage] = useState(0);
  const pageCount = Math.ceil(data.combinations.length / pageSize);
  const page = Math.min(combinationPage, Math.max(0, pageCount - 1));
  const [pairIndex, setPairIndex] = useState(0);
  const known = data.targets.filter((t) => t.known);
  const byDid = new Map(known.map((t, i) => [t.did, { ...t, i }]));
  const pairs = data.pairs.filter((p) => byDid.has(p.a) && byDid.has(p.b));
  const currentPairIndex = pairIndex < pairs.length ? pairIndex : 0;
  const pair = pairs[currentPairIndex];
  const names = known.map((t) => targetName(t.did));
  const breadth = Array.from(
    { length: known.length },
    (_, i) =>
      data.breadth.find((bucket) => bucket.count === i + 1) ?? {
        count: i + 1,
        accounts: 0,
      },
  );
  let caption: string;
  let chartLabel: string;
  let option: (narrow: boolean) => Option;
  let height = 280;
  let onPick: ((index: number, kind?: string) => void) | undefined;
  if (view === "Breadth") {
    caption = "Accounts grouped by how many selected targets they follow.";
    chartLabel = "Accounts by number of targets followed";
    option = () => ({
      xAxis: {
        type: "category",
        name: "Targets followed",
        nameLocation: "middle",
        nameGap: 28,
        data: breadth.map((b) => b.count),
      },
      yAxis: countAxis,
      series: [
        {
          type: "bar",
          name: "Accounts",
          barMaxWidth: 70,
          data: breadth.map((b) => ({
            value: b.accounts,
            itemStyle: {
              color: b.count >= threshold ? green : pale,
              borderRadius: [4, 4, 0, 0],
            },
          })),
        },
      ],
    });
  } else if (view === "Duplication") {
    caption = `Accounts that would drop below the threshold of ${threshold} if you removed that target.`;
    chartLabel = "Accounts each target adds";
    const ranked = [...known].sort((a, b) => b.marginal - a.marginal);
    height = Math.max(160, ranked.length * 28 + 24);
    option = (narrow) => ({
      grid: { top: 4, right: 64 },
      xAxis: { type: "value", show: false },
      yAxis: {
        type: "category",
        inverse: true,
        axisLine: { show: false },
        axisLabel: nameLabel(narrow),
        data: ranked.map((t) => targetName(t.did)),
      },
      series: [
        {
          type: "bar",
          name: "Accounts",
          barMaxWidth: 18,
          itemStyle: { color: sage, borderRadius: [0, 3, 3, 0] },
          label: {
            show: true,
            position: "right",
            formatter: (p: { value: number }) => number(p.value),
          },
          data: ranked.map((t) => t.marginal),
        },
      ],
    });
  } else if (view === "Overlap") {
    const percent = mode === "percent";
    caption = percent
      ? "Share of the row target's followers who also follow the column target. Select a cell to compare that pair."
      : "Accounts that follow both targets. The diagonal counts each target's own followers. Select a cell to compare that pair.";
    chartLabel = "Shared followers between targets";
    const counts = new Map<string, number>();
    for (const p of pairs) {
      counts.set(p.a + "/" + p.b, p.shared);
      counts.set(p.b + "/" + p.a, p.shared);
    }
    const cells = known.flatMap((row, y) =>
      known.flatMap((col, x) => {
        const count =
          x === y ? row.observed : (counts.get(row.did + "/" + col.did) ?? 0);
        return percent && row.observed === 0
          ? []
          : [
              [
                x,
                y,
                percent ? Math.round((count / row.observed) * 100) : count,
              ],
            ];
      }),
    );
    onPick = (index) => {
      const cell = cells[index];
      if (!cell) return;
      const a = known[cell[0]].did,
        b = known[cell[1]].did;
      const found = pairs.findIndex(
        (p) => (p.a === a && p.b === b) || (p.a === b && p.b === a),
      );
      if (found >= 0) setPairIndex(found);
    };
    height = Math.max(270, Math.min(600, known.length * 22 + 110));
    option = (narrow) => ({
      grid: { top: 4 },
      tooltip: {
        formatter: (p: { value: number[] }) => {
          const [x, y, value] = p.value;
          if (x === y)
            return `${names[y]}\n${number(known[y].observed)} followers`;
          return percent
            ? `${value}% of ${names[y]}'s followers\nalso follow ${names[x]}`
            : `${names[y]} and ${names[x]}\n${number(value)} shared followers`;
        },
      },
      xAxis: {
        type: "category",
        data: names,
        axisLabel: { ...nameLabel(narrow), rotate: narrow ? 50 : 30 },
      },
      yAxis: {
        type: "category",
        inverse: true,
        data: names,
        axisLabel: nameLabel(narrow),
      },
      visualMap: {
        show: false,
        min: 0,
        max: percent ? 100 : Math.max(1, ...known.map((t) => t.observed)),
        inRange: { color: ["#f4f6fa", "#acbfe7", "#284b9e"] },
      },
      series: [
        {
          type: "heatmap",
          data: cells,
          itemStyle: { borderColor: "#ffffff", borderWidth: 1 },
          label: {
            show: names.length <= 6,
            formatter: (p: { value: number[] }) =>
              percent ? p.value[2] + "%" : compact(p.value[2]),
          },
        },
      ],
    });
  } else {
    caption =
      "Each point is a target. A thicker link means more shared followers. Select a link to open that pair in Overlap.";
    chartLabel = "Network of shared followers";
    const edges = pairs.filter((p) => p.shared > 0);
    onPick = (index, kind) => {
      if (kind === "edge" && edges[index]) {
        setPairIndex(pairs.indexOf(edges[index]));
        onView("Overlap");
      }
    };
    const largest = Math.max(1, ...pairs.map((p) => p.shared));
    height = 300;
    option = (narrow) => {
      const labelWidth = narrow ? 100 : 150;
      return {
        tooltip: {
          formatter: (p: {
            dataType: string;
            name: string;
            value: number;
            data: { source: string; target: string };
          }) =>
            p.dataType === "edge"
              ? `${targetName(p.data.source)} and ${targetName(p.data.target)}\n${number(p.value)} shared followers`
              : `${p.name}\n${number(p.value)} followers`,
        },
        series: [
          {
            type: "graph",
            layout: "circular",
            // One-finger drags scroll the page on touch screens, pinch still zooms.
            roam: coarsePointer ? "scale" : true,
            // Room for the labels of the outermost points.
            left: labelWidth / 2,
            right: labelWidth / 2,
            top: 20,
            bottom: 40,
            label: {
              show: known.length <= 16,
              position: "bottom",
              width: labelWidth,
              overflow: "truncate",
            },
            data: known.map((t) => ({
              id: t.did,
              name: targetName(t.did),
              value: t.observed,
              symbolSize: Math.min(36, 14 + Math.log2(1 + t.observed)),
              itemStyle: { color: green },
            })),
            links: edges.map((p) => ({
              source: p.a,
              target: p.b,
              value: p.shared,
              lineStyle: {
                color: sage,
                width: 1 + 6 * Math.sqrt(p.shared / largest),
              },
            })),
            emphasis: { focus: "adjacency" },
          },
        ],
      };
    };
  }
  return (
    <section className="panel analysis">
      <h2 className="sr-only">Analysis</h2>
      <div className="tabs" role="group" aria-label="Analysis view">
        {views.map((name) => (
          <button
            key={name}
            aria-pressed={view === name}
            onClick={() => onView(name)}
          >
            {name}
          </button>
        ))}
      </div>
      <div className="analysis-body">
        <div className="caption">
          <p>{caption}</p>
          {view === "Overlap" && (
            <select
              value={mode}
              aria-label="Overlap units"
              onChange={(e) => setMode(e.target.value)}
            >
              <option value="count">Accounts</option>
              <option value="percent">% of row's followers</option>
            </select>
          )}
        </div>
        {known.length === 0 ? (
          <p className="notice">
            No verified target data is available for this selection.
          </p>
        ) : (
          <>
            <Chart
              onPick={onPick}
              label={chartLabel}
              option={option}
              height={height}
            />
            {view === "Breadth" && (
              <p className="legend">
                <span /> Below threshold <span className="qualifying" /> Meets
                threshold ({threshold}+)
              </p>
            )}
          </>
        )}
        {view === "Overlap" && pair && (
          <div className="pair">
            <label>
              Pair
              <select
                value={currentPairIndex}
                onChange={(e) => setPairIndex(Number(e.target.value))}
              >
                {pairs.map((p, i) => (
                  <option key={p.a + p.b} value={i}>
                    {targetName(p.a)} × {targetName(p.b)}
                  </option>
                ))}
              </select>
            </label>
            <strong>{number(pair.shared)} shared followers</strong>
          </div>
        )}
        {view === "Network" && (
          <details>
            <summary>
              Exact target combinations ({number(data.combinations.length)})
            </summary>
            <div className="rows">
              {data.combinations
                .slice(page * pageSize, (page + 1) * pageSize)
                .map((c) => (
                  <div className="row" key={c.targets.join("/")}>
                    <span title={c.targets.join(", ")}>
                      {c.targets.map(targetName).join(" + ")}
                    </span>
                    <b>{number(c.accounts)}</b>
                  </div>
                ))}
            </div>
            {pageCount > 1 && (
              <div className="pager">
                <button
                  className="btn"
                  disabled={page === 0}
                  onClick={() => setCombinationPage(page - 1)}
                >
                  Previous
                </button>
                <span>
                  Page {page + 1} of {number(pageCount)}
                </span>
                <button
                  className="btn"
                  disabled={page + 1 >= pageCount}
                  onClick={() => setCombinationPage(page + 1)}
                >
                  Next
                </button>
              </div>
            )}
          </details>
        )}
        {(view === "Breadth"
          ? breadth.length > 0
          : view === "Duplication" && data.targets.length > 0) && (
          <details>
            <summary>View chart data</summary>
            <div className="rows">
              {view === "Breadth"
                ? breadth.map((b) => (
                    <div key={b.count} className="row">
                      <span>{b.count} followed</span>
                      <b>{number(b.accounts)}</b>
                    </div>
                  ))
                : data.targets.map((t) => (
                    <div key={t.did} className="row">
                      <span title={t.did}>{targetName(t.did)}</span>
                      <b>{t.known ? number(t.marginal) : "Not checked yet"}</b>
                    </div>
                  ))}
            </div>
          </details>
        )}
      </div>
    </section>
  );
}
