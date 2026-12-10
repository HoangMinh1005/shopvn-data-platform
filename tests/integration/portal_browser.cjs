/* Headless web application tests. PLAYWRIGHT_MODULE and BROWSER_BIN can select local installations. */
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");

async function main() {
  const browser = await chromium.launch({executablePath:process.env.BROWSER_BIN||undefined,headless:true});
  const root="http://127.0.0.1:18110";
  const results = [];
  try {
    const page=await browser.newPage({viewport:{width:1440,height:1000},acceptDownloads:true});
    const errors=[];
    page.on("pageerror",e=>errors.push(e.message));
    async function select(id, path=id) {
      const response=page.waitForResponse(r=>r.url().includes(path==="ops"?"/api/ops":"/api/view/"+path+"?"));
      await page.locator("button[data-view='"+id+"']").last().click();
      const res=await response;
      assert.equal(res.status(),200,await res.text());
      if(path!=="ops") await page.locator("#detail").waitFor({state:"visible"});
      return res.json();
    }
    await page.goto(root);
    await page.locator("#detail").waitFor({state:"visible"});
    assert.match(await page.locator("#cards").innerText(),/FIN02/);
    fs.mkdirSync("runtime/s7/browser",{recursive:true});
    await page.screenshot({path:"runtime/s7/browser/finance-desktop.png",fullPage:true});
    await page.locator("#start").fill("2026-06-30");
    await page.locator("#end").fill("2026-06-30");
    await page.locator("#channel").selectOption("direct_web");
    const filtered=page.waitForResponse(r=>r.url().includes("channel=direct_web"));
    await page.getByRole("button",{name:"Áp dụng",exact:true}).click();
    const selected=await (await filtered).json();
    assert.equal(selected.rows.length,1);
    assert.equal(selected.rows[0][1],"direct_web");
    assert.equal(selected.rows[0][4],"30301714500.00");
    const download=page.waitForEvent("download");
    await page.locator("#download").click();
    assert.match((await download).suggestedFilename(),/\.csv$/);
    results.push("finance-date-channel-and-csv");
    await select("settlement");
    await select("discounts");
    await select("logistics");
    await select("customers");
    await select("campaigns");
    await select("cohorts");
    await select("loyalty");
    await select("loyalty-history");
    await select("products");
    await select("product-sales");
    await select("ratings");
    await select("quality");
    await select("price-watch");
    await select("inventory");
    await select("eod");
    assert.match(await page.locator("#description").innerText(),/60 giây/);
    const simulation=await select("simulated");
    assert.equal(simulation.origin,"simulated");
    assert.match(await page.locator("#origin").innerText(),/mô phỏng/);
    const ops=await select("ops");
    assert.equal(ops.stale,false);
    assert.ok(Object.hasOwn(ops.sla,"logistics"));
    results.push("real-marts-all-tabs-and-ops");
    await page.setViewportSize({width:390,height:844});
    await select("finance");
    assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
    await page.screenshot({path:"runtime/s7/browser/finance-mobile.png",fullPage:true});
    const next=page.waitForResponse(r=>r.url().includes("page=2"));
    await page.locator("#next").click();
    assert.equal((await (await next).json()).page,2);
    await page.locator("#start").fill("2026-05-01");
    await page.locator("#end").fill("2026-05-02");
    await page.getByRole("button",{name:"Áp dụng",exact:true}).click();
    await page.getByText("Không có dữ liệu trong bộ lọc này.",{exact:false}).waitFor();
    await page.route("**/api/view/finance?*",route=>route.fulfill({status:503,json:{error:"Fixture: mất kết nối Trino"}}));
    await page.locator("#reset").click();
    await page.getByText("Fixture: mất kết nối Trino").waitFor();
    assert.equal(errors.length,0,errors.join("\n"));
    results.push("mobile-no-horizontal-overflow-pagination-empty-error");
    fs.writeFileSync("runtime/s7/browser/verification.json",JSON.stringify({status:"passed",checks:results,uncaught_errors:errors.length},null,2));
    console.log("Portal browser acceptance passed:",results.join(", "));
  } finally { await browser.close(); }
}
main().catch(error=>{console.error(error);process.exitCode=1;});
