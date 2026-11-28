import { useEffect, useRef, useState } from "react";
import * as echarts from "echarts/core";
import { BarChart, LineChart, HeatmapChart, GraphChart } from "echarts/charts";
import {
  GridComponent,
  TooltipComponent,
  VisualMapComponent,
  LegendComponent,
} from "echarts/components";
import { CanvasRenderer } from "echarts/renderers";
import { number } from "./data";
echarts.use([
  BarChart,
  LineChart,
  HeatmapChart,
  GraphChart,
  GridComponent,
  TooltipComponent,
  VisualMapComponent,
  LegendComponent,
  CanvasRenderer,
]);
const text = "#343943";
const axis = {
  axisLine: { lineStyle: { color: "#cdd0d5" } },
  axisTick: { show: false },
  axisLabel: { color: "#5a606b", hideOverlap: true },
  splitLine: { lineStyle: { color: "#e4e5e8" } },
};
echarts.registerTheme("terrarium", {
  color: ["#3157ba", "#c77a46", "#4a7999"],
  textStyle: {
    fontFamily: "Inter Variable, system-ui, sans-serif",
    color: text,
  },
  // The grid shrinks to fit its axis labels, so no chart needs fixed margins.
  grid: {
    left: 4,
    right: 16,
    top: 16,
    bottom: 4,
    outerBoundsMode: "same",
    outerBoundsContain: "all",
  },
  categoryAxis: axis,
  valueAxis: axis,
  timeAxis: axis,
  legend: { textStyle: { color: text } },
});
/** Charts narrower than this get the compact form of their option. */
const compactWidth = 520;
export type Option = echarts.EChartsCoreOption;
export function Chart({
  option,
  label,
  height = 270,
  onPick,
}: {
  /** A function receives whether the chart is narrow, to shorten its labels. */
  option: Option | ((compact: boolean) => Option);
  label: string;
  height?: number;
  onPick?: (index: number, kind?: string) => void;
}) {
  const element = useRef<HTMLDivElement>(null);
  const chart = useRef<echarts.EChartsType | null>(null);
  const [compact, setCompact] = useState(false);
  useEffect(() => {
    if (!element.current) return;
    const instance = echarts.init(element.current, "terrarium");
    chart.current = instance;
    const observer = new ResizeObserver(([entry]) => {
      setCompact(entry.contentRect.width < compactWidth);
      instance.resize();
    });
    observer.observe(element.current);
    return () => {
      observer.disconnect();
      instance.dispose();
      chart.current = null;
    };
  }, []);
  const resolved = typeof option === "function" ? option(compact) : option;
  useEffect(() => {
    chart.current?.setOption(
      {
        animation: false,
        ...resolved,
        tooltip: {
          renderMode: "richText",
          confine: true,
          valueFormatter: (value: unknown) =>
            typeof value === "number" ? number(value) : String(value ?? ""),
          ...(resolved.tooltip as object | undefined),
        },
      },
      true,
    );
  }, [resolved]);
  useEffect(() => {
    const instance = chart.current;
    if (!instance || !onPick) return;
    const click = (p: unknown) => {
      const event = p as { dataIndex: number; dataType?: string };
      onPick(event.dataIndex, event.dataType);
    };
    instance.on("click", click);
    return () => {
      instance.off("click", click);
    };
  }, [onPick]);
  return (
    <div
      ref={element}
      role="img"
      aria-label={label}
      style={{ width: "100%", height }}
    />
  );
}
