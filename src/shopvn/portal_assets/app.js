"use strict";
const $ = id => document.getElementById(id);
const el = (tag, text) => {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  return node;
};
const groups = {
  finance: ["Tài chính", ["finance", "settlement", "discounts"]],
  logistics: ["Giao vận", ["logistics"]],
  customers: ["Khách hàng", ["customers", "spend-daily", "spend-monthly", "campaigns", "cohorts", "loyalty", "loyalty-history"]],
  products: ["Sản phẩm", ["products", "product-sales", "ratings", "quality", "price-watch"]],
  inventory: ["Tồn kho", ["inventory", "eod"]],
  simulated: ["Mô phỏng", ["simulated"]],
  ops: ["Vận hành", ["ops"]],
};
const pages = {
  finance: ["Doanh số", "Hiệu quả bán hàng", "FIN02 là net direct sau hoàn tiền. FIN05 là net đối tác báo cáo, không phải tiền về ngân hàng. Biểu đồ chỉ so giá trị hàng hóa cùng cơ sở."],
  settlement: ["Settlement", "Lịch đối soát sàn", "Ngày dự kiến T+15, không phải thanh toán thực nhận. Dữ liệu thiếu giữ trống và có nhãn độ phủ."],
  discounts: ["Giảm giá direct", "Giảm giá trên đơn direct", "Đếm tiền giảm giá trên đơn một lần. Giảm giá trên từng dòng hàng nằm trong báo cáo So sánh kênh; không cộng hai loại như cùng một nguồn chi phí."],
  logistics: ["Hiệu suất giao hàng", "Hiệu suất giao hàng", "Tỷ lệ giao thành công chỉ tính trên shipment đã kết thúc. Không tìm thấy shipment không phải giao thất bại."],
  customers: ["Top chi tiêu", "Chi tiêu khách hàng", "Xếp hạng theo tháng của khách direct. Số chi tiêu là proxy vì refund không tách từng thành phần."],
  "spend-daily": ["Trung bình ngày", "Chi tiêu trung bình theo ngày", "Tiền hàng sau hoàn theo ước tính chia cho số khách distinct có đơn direct đủ điều kiện trong ngày."],
  "spend-monthly": ["Trung bình tháng", "Chi tiêu trung bình theo tháng", "Tiền hàng sau hoàn theo ước tính chia cho số khách distinct trong tháng; không lấy trung bình của các ngày. Mốc lọc là ngày đầu tháng."],
  campaigns: ["Chiến dịch", "Hiệu quả gắn với voucher", "Đơn gắn với voucher và phần giảm giá quan sát. Không diễn giải thành ROI hoặc doanh thu tăng thêm do chiến dịch."],
  cohorts: ["Vòng đời", "Vòng đời khách hàng", "Mua lại 30 ngày và không hoạt động 90 ngày chỉ có kết quả khi đủ thời gian quan sát."],
  loyalty: ["Hạng thành viên", "Chi tiêu theo hạng thành viên", "Hạng dựa trên dữ liệu đã quan sát; phiên bản dùng làm mốc ban đầu không phải lịch sử được khôi phục."],
  "loyalty-history": ["Lịch sử hạng", "Lịch sử hạng thành viên", "Các phiên bản SCD2 từ ngày hệ thống bắt đầu quan sát. Ngày lọc là ngày phiên bản bắt đầu; không có lịch sử trước đó."],
  products: ["Xếp hạng", "Xếp hạng sản lượng", "Tháng/kênh thiếu dữ liệu không được xếp hạng. Sản lượng quan sát không phải tổng tháng đầy đủ nếu độ phủ còn thiếu."],
  "product-sales": ["So sánh kênh", "Sản lượng và giá trị hàng", "Có số dòng và số đơn vị bán dưới giá vốn theo giá bán đơn vị quan sát. Biên ước tính không phải lợi nhuận ròng."],
  ratings: ["Đánh giá", "Đánh giá theo danh mục và kênh", "Chỉ có đánh giá từ kênh bán direct; dùng danh mục quan sát gần nhất. Đọc điểm và số lượt cùng nhau."],
  quality: ["Ngoại lệ nguồn", "Ngoại lệ dữ liệu", "Các bất thường được ghi nhận để điều tra; không sửa trực tiếp dữ liệu nguồn."],
  "price-watch": ["Giá vốn", "Cảnh báo giá vốn", "So giá vốn với giá niêm yết tại lần quan sát gần nhất. Không coi giá niêm yết là giá bán thực tế."],
  inventory: ["Tồn hiện tại", "Tồn kho tại lần quan sát", "Không cộng tồn qua ngày. Days-of-stock và sell-through không hiển thị số khi thiếu dữ liệu đầu vào."],
  eod: ["Tồn cuối ngày", "Quan sát cuối ngày", "Chỉ hiển thị snapshot đạt cửa sổ 60 giây sau 00:00. Không suy ngược tồn cuối ngày tháng 6."],
  simulated: ["Luồng mô phỏng", "Theo dõi dữ liệu mô phỏng", "Kết quả Kafka → Spark trên namespace riêng. Số liệu này không cộng vào báo cáo doanh thu hoặc tồn kho nguồn."],
  ops: ["Giám sát", "Giám sát pipeline", "Kiểm tra trạng thái dịch vụ, thời điểm kết thúc, đối soát và SLA. Chạy lại tháng 6 không thay thế dữ liệu D−1."],
};
const byChannel = new Set(["finance","settlement","discounts","logistics","campaigns","products","product-sales","quality","ratings"]);
const directOnly = new Set(["discounts","logistics","campaigns","quality","ratings"]);
const columns = {business_date:"Ngày nghiệp vụ",order_date:"Ngày đặt đơn",report_date:"Ngày dự kiến",channel:"Kênh",coverage_status:"Độ phủ",data_as_of:"Dữ liệu quan sát lúc",published_at:"Công bố lúc",stock_observed_at:"Quan sát tồn lúc",partner_reported_net:"FIN05 · VND",direct_net_customer_amount:"FIN02 · VND",comparable_merchandise:"Giá trị hàng · VND",eligible_orders:"Đơn đủ điều kiện",units_sold:"Sản lượng",carrier:"Đơn vị vận chuyển",province:"Tỉnh",fetch_status:"Trạng thái API",shipment_status:"Trạng thái giao",failure_reason:"Nguyên nhân",orders:"Số đơn",delivered:"Đã giao",terminal:"Đơn kết thúc",failed:"Giao lỗi",returned:"Hoàn về",customer_ref:"Mã khách đã mã hóa",spend_rank:"Hạng",spend_proxy:"Chi tiêu proxy · VND",product_id:"Mã sản phẩm",product_name:"Sản phẩm",warehouse_id:"Kho",stock_qty:"Tồn kho",best_sales_rank:"Hạng bán nhanh",slow_sales_rank:"Hạng bán chậm",avg_rating:"Điểm trung bình",review_count:"Số đánh giá",merchandise_amount:"Tiền hàng · VND",margin_proxy:"Biên ước tính · VND",days_of_stock:"Ngày tồn dự tính",sell_through:"Sell-through"};
const labels = {direct_web:"Web",direct_app:"Ứng dụng",lazada:"Lazada",shopee:"Shopee",tiktok:"TikTok",verified:"Đã xác minh",verified_snapshot:"Snapshot đã đối soát",partial_month_no_rank:"Tháng thiếu phạm vi",not_found:"Không tìm thấy",success:"Thành công",failed:"Thất bại",running:"Đang chạy",sales_window_incomplete:"Thiếu ngày bán hàng",missing_opening_stock_and_receipts:"Thiếu tồn đầu kỳ và nhập hàng"};
Object.assign(columns,{category:"Danh mục",below_cost_lines:"Dòng bán dưới giá vốn",below_cost_units:"Đơn vị bán dưới giá vốn",cost_observed_lines:"Dòng có giá vốn",valid_from:"Bắt đầu quan sát",valid_to:"Kết thúc hiệu lực",is_current:"Phiên bản hiện hành",loyalty_tier:"Hạng thành viên",capture_lag_seconds:"Trễ cutoff (giây)",policy_version:"Chính sách"});
Object.assign(columns,{header_discount_amount:"Giảm giá trên đơn · VND",item_discount_amount:"Giảm giá dòng direct · VND",implied_partner_deduction:"Khoản khấu trừ suy ra · VND",aov_merchandise:"Giá trị hàng/đơn · VND"});
Object.assign(columns,{avg_spend_proxy:"Chi tiêu proxy/khách · VND",customers:"Số khách",net_customer_amount:"Net khách trả · VND"});
Object.assign(labels,{web:"Web",app:"Ứng dụng",missing:"Thiếu file",checksum_mismatch:"Sai checksum",unknown:"Không xác định"});
const num = new Intl.NumberFormat("vi-VN", {maximumFractionDigits:2});
function fmt(value) {
  if (value === null || value === undefined) return "—";
  if (typeof value === "boolean") return value ? "Có" : "Không";
  if (typeof value === "number") return num.format(value);
  if (typeof value === "string" && /^-?\d+\.\d+$/.test(value)) {
    const [integer, fraction] = value.split(".");
    return num.format(BigInt(integer)) + (/^0+$/.test(fraction) ? "" : "," + fraction);
  }
  return typeof value === "string" ? value.split(", ").map(x=>labels[x] || x).join(", ") : String(value);
}
let view = "finance", group = "finance", current = null, controller = null;
function button(label, id, callback, active) {
  const node = el("button", label);
  node.type = "button";
  node.dataset.view = id;
  if (active) node.setAttribute("aria-current", "page");
  node.addEventListener("click", callback);
  return node;
}
function navigate(id) {
  view = id;
  group = Object.keys(groups).find(g => groups[g][1].includes(view));
  $("nav").replaceChildren(...Object.entries(groups).map(([key, [label, names]]) => button(label, key, () => navigate(names[0]), key === group)));
  const subs = groups[group][1];
  $("subnav").replaceChildren(...(subs.length > 1 ? subs.map(key => button(pages[key][0], key, () => navigate(key), key === view)) : []));
  $("kicker").textContent = groups[group][0].toLocaleUpperCase("vi-VN");
  $("title").textContent = pages[id][1];
  $("description").textContent = pages[id][2];
  $("origin").textContent = view === "simulated" ? "Dữ liệu mô phỏng" : "Dữ liệu nguồn";
  $("origin").classList.toggle("simulated", view === "simulated");
  $("filters").hidden = view === "ops";
  $("channel-field").hidden = !byChannel.has(view);
  $("carrier-field").hidden = view !== "logistics";
  for (const option of $("channel").options) {
    option.hidden = directOnly.has(view) && !["all","direct_web","direct_app"].includes(option.value);
  }
  $("end").disabled = view === "inventory";
  $("channel").value = "all";
  $("carrier").value = "all";
  load();
}
function card(label, value) {
  const node = el("article");
  node.className = "card";
  node.append(el("p",label),el("strong",fmt(value)));
  return node;
}
function showOps(payload) {
  const container = $("operations");
  container.hidden = false;
  const health = el("section");
  health.append(el("h2","Kiểm tra dịch vụ"),el("p",payload.stale ? "Bộ giám sát chưa có heartbeat mới." : "Heartbeat: " + payload.last_poll));
  const services = el("ul");
  for (const [name, up] of Object.entries(payload.services)) services.append(el("li",name + (up ? " · Hoạt động" : " · Gián đoạn")));
  health.append(services);
  const links = el("p");
  for (const [label,href] of [["Mở Airflow","http://127.0.0.1:18081"],["Mở Grafana","http://127.0.0.1:13000"],["Xem cảnh báo Prometheus","http://127.0.0.1:19090/alerts"]]) {
    const link = el("a",label); link.href = href; link.target = "_blank"; link.rel = "noreferrer"; links.append(link);
  }
  health.append(links);
  const sla = el("section");
  sla.append(el("h2","SLA trước 08:00 · dữ liệu D−1"));
  for (const [key,label] of [["direct","Direct"],["marketplace","Marketplace"],["logistics","Logistics"]]) {
    const value = payload.sla[key];
    sla.append(el("p",label + ": " + ({missed:"Quá hạn",met:"Đã đạt trong ngày",pending:"Chưa đến hạn",unavailable:"Chưa có bằng chứng"}[value] || "Chưa có bằng chứng")));
  }
  sla.append(el("p","EOD gần nhất: " + fmt(payload.last_eod)));
  const titles = {latest_run:"Finance direct",marketplace:"Marketplace",inventory:"Tồn kho",logistics:"Logistics"};
  const attrs = {dag_run_id:"Airflow run",status:"Trạng thái",business_date:"Ngày nghiệp vụ",start_date:"Từ ngày",end_date:"Đến ngày",finished_at:"Kết thúc",source_max_date:"Nguồn đến ngày",amount_delta:"Lệch đối soát",requested:"Đơn kỳ vọng",found:"Có shipment",not_found:"Không có shipment",transport_failed:"Lỗi truyền tải",expected_files:"File kỳ vọng",verified_files:"File hợp lệ",missing_files:"File thiếu",rejected_files:"File từ chối",eod_eligible:"Đủ điều kiện EOD"};
  const runs = Object.entries(payload.runs).map(([name,run]) => {
    const section = el("section");section.append(el("h2",titles[name]));
    for (const [k,v] of Object.entries(run)) section.append(el("div",attrs[k] + ": " + fmt(v)));
    return section;
  });
  const alerts = el("section");
  alerts.append(el("h2","Cảnh báo audit đang mở"));
  if (!payload.alerts.length) {
    alerts.append(el("p",payload.stale ? "Chưa có trạng thái đáng tin cậy." : "Không có cảnh báo audit mở."));
  }
  const kinds = {pipeline_failed:"Pipeline direct lỗi",validation_failed:"Đối soát thất bại",task_retry:"Task phải thử lại",marketplace_failed:"Pipeline marketplace lỗi",marketplace_incomplete:"Marketplace thiếu dữ liệu",inventory_failed:"Pipeline tồn kho lỗi"};
  for (const {kind,n} of payload.alerts) alerts.append(el("p",(kinds[kind] || kind) + " · " + fmt(n)));
  container.replaceChildren(health,sla,alerts,...runs);
}
function show(payload) {
  current = payload;
  $("start").value = payload.start;
  $("end").value = payload.end;
  $("channel").value = payload.channel;
  $("carrier").value = payload.carrier;
  let metrics = payload.summary;
  if (view === "logistics" && metrics.length) {
    const values = metrics.map(x=>x[1]);
    const percent = (n,d) => d ? num.format(100*n/d) + "%" : null;
    metrics = [metrics[0],["Giao thành công",percent(values[1],values[2])],["Giao lỗi hoặc hoàn về",values[2] ? percent(values[2]-values[1],values[2]) : null],["Shipment hoàn về",percent(values[9],values[2])],["Trễ ETA",percent(values[3],values[4])],["Phải giao lại",percent(values[5],values[6])],["Giờ giao trung bình",values[8] ? values[7]/values[8]/3600 : null]];
  }
  $("cards").replaceChildren(...metrics.map(([label,value])=>card(label,value)));
  const chart = $("chart");
  chart.hidden = !payload.chart.length;
  chart.replaceChildren(el("h2","Giá trị hàng hóa theo kênh"));
  const max = Math.max(1,...payload.chart.map(x=>Number(x[1])||0));
  for (const [name,value,n,scope] of payload.chart) {
    const line=el("div");line.className="bar-row";
    const meter=el("meter");meter.min=0;meter.max=max;meter.value=Number(value)||0;meter.setAttribute("aria-label",fmt(name)+" "+fmt(value)+" VND");
    line.append(el("span",fmt(name)),meter,el("span",fmt(value)+" · "+n+"/"+scope+" ngày"));chart.append(line);
  }
  $("detail").hidden = false;
  $("range").textContent = payload.start+" đến "+payload.end+" · 25 dòng mỗi trang";
  const tr = el("tr");tr.append(...payload.columns.map(c=>{const th=el("th",columns[c]||c.replaceAll("_"," "));th.scope="col";return th;}));
  $("headers").replaceChildren(tr);
  $("rows").replaceChildren(...payload.rows.map(r=>{const row=el("tr");row.append(...r.map(v=>el("td",fmt(v))));return row;}));
  $("prev").disabled = payload.page===1;
  $("next").disabled = !payload.has_next;
  $("download").disabled = !payload.rows.length;
  $("page").textContent = "Trang "+payload.page;
  $("message").textContent = payload.rows.length ? "" : "Không có dữ liệu trong bộ lọc này. Chọn «Kỳ có dữ liệu» để quay lại phạm vi quan sát.";
}
async function load(params={}) {
  controller?.abort();
  const request = new AbortController();controller=request;
  const target = view;
  current = null;
  $("message").classList.remove("error");$("message").textContent="Đang đọc dữ liệu…";
  $("cards").replaceChildren();$("detail").hidden=true;$("chart").hidden=true;$("operations").hidden=true;
  try {
    const path=target==="ops"?"/api/ops":"/api/view/"+target+"?"+new URLSearchParams(params);
    const response=await fetch(path,{signal:request.signal});
    const result=await response.json();
    if (!response.ok) throw new Error(result.error || "Không tải được dữ liệu.");
    if (controller!==request) return;
    if (target==="ops") {showOps(result);$("message").textContent="";} else {show(result);}
  } catch (error) {
    if (controller!==request||error.name==="AbortError") return;
    $("message").classList.add("error");$("message").textContent=error.message;
  }
}
$("filters").addEventListener("submit",event=>{
  event.preventDefault();
  load({start:$("start").value,end:view==="inventory"?$("start").value:$("end").value,channel:byChannel.has(view)?$("channel").value:"all",carrier:view==="logistics"?$("carrier").value:"all"});
});
$("reset").addEventListener("click",()=>load());
for (const [id,step] of [["prev",-1],["next",1]]) $(id).addEventListener("click",()=>{
  if(current)load({start:current.start,end:current.end,channel:current.channel,carrier:current.carrier,page:current.page+step});
});
$("download").addEventListener("click",()=>{
  if(!current?.rows.length)return;
  const csv=value=>{
    let s=value===null?"":String(value);
    if (/^[\s]*[=+\-@]/.test(s)&&!/^[-+]?\d+(\.\d+)?$/.test(s))s="'"+s;
    return '"'+s.replaceAll('"','""')+'"';
  };
  const text=[current.columns,...current.rows].map(row=>row.map(csv).join(",")).join("\r\n");
  const href=URL.createObjectURL(new Blob(["\uFEFF",text],{type:"text/csv;charset=utf-8"}));
  const link=el("a");link.href=href;link.download="shopvn-"+view+"-"+current.page+".csv";link.click();
  setTimeout(()=>URL.revokeObjectURL(href),3000);
});
navigate("finance");
