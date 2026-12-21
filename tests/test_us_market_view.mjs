import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { runInNewContext } from "node:vm";

const html = readFileSync(new URL("../index.html", import.meta.url), "utf8");
const functions = ["escapeHtml", "formatNumber", "renderUsMarket"].map(name => {
  const start = html.indexOf(`function ${name}(`);
  return html.slice(start, html.indexOf("\n        function ", start));
});
const render = runInNewContext(functions.join("\n") + "\nrenderUsMarket");
const asOf = "2026/12/21";

function series() {
  const bars = Array.from({ length: 31 }, (_, i) => ({
    date: new Date(Date.UTC(2026, 11, 18 - i)).toISOString().slice(0, 10),
    open: 21, high: 23, low: 19, close: i % 2 ? 22 : 20, ma5: 21, ma20: 22,
  })).reverse();
  return { date: "2026-12-18", bars, status: "ok", signal: "測試訊號", changePct: -9.09,
    ma5: 21, ma20: 22, low60: 17.95, high60: 25.35, percentile60: 33.9 };
}

test("five US charts show the latest 30 candles, actual dates, averages and percentile", () => {
  const instruments = Object.fromEntries(["TSM", "VIX", "SOX", "NAS", "SP500"].map(k => [k, series()]));
  const view = render({ asOf, instruments });
  assert.match(view, /id="usMarketWatch" data-date="2026\/12\/21"/);
  assert.equal(view.match(/datetime="2026-12-18"/g).length, 5);
  assert.equal(view.match(/<line /g).length, 150);
  assert.equal(view.match(/us-candle us-rise/g).length, 75);
  assert.equal(view.match(/us-candle us-fall/g).length, 75);
  assert.equal(view.match(/<path class="us-(fast|slow)"/g).length, 10);
  assert.equal(view.match(/第 33.9 百分位/g).length, 2);
  assert.match(view, /-9.09%/);
  assert.doesNotMatch(view, /2026-11-18/);
});

test("absent, invalid and stale candles never produce current signals", () => {
  assert.equal(render(null), "");
  const VIX = { ...series(), status: "stale" };
  const TSM = series();
  TSM.bars.at(-1).close = null;
  const view = render({ asOf, instruments: { VIX, TSM } });
  assert.equal(view.match(/data-status="missing"/g).length, 4);
  assert.match(view, /尚未更新/);
  assert.doesNotMatch(view, /測試訊號|NaN|undefined/);
});

test("flat, short histories and unavailable averages render safely", () => {
  const TSM = { date: "2026-12-18", bars: [
    { date: "2026-12-18", open: 210, high: 210, low: 210, close: 210, ma5: null, ma20: null },
  ], signal: "<b>資料不足</b>" };
  const view = render({ asOf, source: "A & B", instruments: { TSM } });
  assert.doesNotMatch(view, /NaN|Infinity|undefined|<path class="us-|<b>資料不足/);
  assert.match(view, /A &amp; B/);
  assert.match(view, /僅有 1 個交易日/);
  assert.match(view, /&lt;b&gt;資料不足/);
});
