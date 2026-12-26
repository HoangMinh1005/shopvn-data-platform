"use strict";
const $ = id => document.getElementById(id);
const el = (tag, text) => {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  return node;
};
const groups = {
  finance: ["Tài chính", ["finance"]],
  logistics: ["Giao vận", ["logistics"]],
  inventory: ["Tồn kho", ["inventory", "eod"]],
  customers:["Khách hàng & sản phẩm", ["customer-overview", "product-overview"]],
  dataquality: ["Chất lượng dữ liệu", ["data-quality", "quality"]],
  simulation: ["Mô phỏng kênh bán", ["streaming"]],
};
const pages = {
  "customer-overview": ["Khách hàng", "Khách hàng và chi tiêu", "Số khách có đơn, chi tiêu theo hạng thành viên và mức tập trung doanh thu vào nhóm khách chi nhiều nhất. Chi tiêu là ước tính, chưa tách phần hoàn tiền."],
  "product-overview": ["Sản phẩm", "Sản phẩm và danh mục", "Danh mục nào tạo tiền hàng nhiều nhất, và sản phẩm nào đang bán dưới giá vốn cần xem lại giá."],
  finance: ["Doanh thu", "Doanh thu theo kênh", "Web và ứng dụng tính sau hoàn tiền. Đối soát sàn tính riêng sau phí."],
  settlement: ["Đối soát", "Đối soát với sàn thương mại", "Số tiền sàn báo cáo sẽ chuyển, tính theo ngày dự kiến (T+15). Đây không phải số tiền đã nhận."],
  discounts: ["Giảm giá", "Giảm giá trên đơn hàng trực tiếp", "Tổng tiền giảm giá áp dụng trên đơn hàng, tính một lần cho mỗi đơn."],
  logistics: ["Giao hàng", "Hiệu quả giao hàng", "Tỷ lệ giao thành công chỉ tính trên các đơn đã kết thúc giao. Đơn chưa có thông tin vận chuyển được báo riêng."],
  customers: ["Chi tiêu khách", "Khách hàng chi tiêu nhiều nhất", "Xếp hạng khách mua trực tiếp theo tháng. Chi tiêu là ước tính, chưa tách riêng phần hoàn tiền."],
  "spend-daily": ["Theo ngày", "Chi tiêu trung bình theo ngày", "Doanh thu sau hoàn tiền chia cho số khách có đơn trong ngày."],
  "spend-monthly": ["Theo tháng", "Chi tiêu trung bình theo tháng", "Doanh thu sau hoàn tiền chia cho số khách trong tháng. Không lấy trung bình của các ngày."],
  cohorts: ["Quay lại", "Khách quay lại và rời bỏ", "Tỷ lệ khách mua lại trong 30 ngày và khách không quay lại sau 90 ngày. Chỉ có kết quả khi đã đủ thời gian theo dõi."],
  loyalty: ["Hạng thành viên", "Chi tiêu theo hạng thành viên", "Hạng thành viên theo dữ liệu đã ghi nhận. Dữ liệu trước khi bắt đầu theo dõi không được khôi phục."],
  "loyalty-history": ["Lịch sử hạng", "Lịch sử thay đổi hạng", "Các lần khách được xếp hạng kể từ khi bắt đầu theo dõi."],
  campaigns: ["Khuyến mãi", "Hiệu quả voucher", "Đơn hàng dùng voucher và số tiền giảm tương ứng. Không ước tính doanh thu tăng thêm do chiến dịch."],
  products: ["Bán chạy", "Sản phẩm bán chạy theo tháng", "Xếp hạng sản phẩm theo số lượng bán. Tháng hoặc kênh thiếu dữ liệu không được xếp hạng."],
  "product-sales": ["Theo kênh", "Số lượng và giá trị theo kênh", "Số lượng và giá trị hàng bán theo sản phẩm. Sản phẩm bán dưới giá vốn được đánh dấu riêng; biên lợi nhuận là ước tính."],
  ratings: ["Đánh giá", "Đánh giá theo danh mục", "Điểm đánh giá và số lượt đánh giá từ kênh bán trực tiếp."],
  "price-watch": ["Giá vốn", "Sản phẩm có giá vốn cao hơn giá bán", "So sánh giá vốn với giá niêm yết tại lần ghi nhận gần nhất. Giá niêm yết không phải giá bán thực tế."],
  inventory: ["Tồn hiện tại", "Tồn kho hiện tại", "Số lượng tồn tại thời điểm ghi nhận gần nhất. Không cộng tồn qua các ngày."],
  eod: ["Tồn cuối ngày", "Tồn kho cuối ngày", "Tồn kho ghi nhận sau 00:00 trong 60 giây, theo từng kho. Chỉ hiển thị khi có đủ dữ liệu ghi nhận."],
  "data-quality": ["Đầy đủ dữ liệu", "Tình trạng dữ liệu bán hàng", "Từng ngày và kênh có đủ file đối soát hay không. Ô thiếu dữ liệu không được tính là 0."],
  quality: ["Bất thường", "Bất thường trong dữ liệu", "Các trường hợp bất thường cần kiểm tra. Không sửa trực tiếp dữ liệu gốc."],
  streaming: ["Luồng đơn hàng", "Luồng đơn hàng realtime", "Hệ thống kiểm tra luồng xử lý bằng dữ liệu giả lập tháng 12."],
};
const questions = {
  "customer-overview": "Doanh thu có phụ thuộc vào một nhóm khách nhỏ không, và hạng thành viên nào đóng góp nhiều nhất?",
  "product-overview": "Danh mục nào tạo tiền hàng nhiều nhất, và sản phẩm nào đang bán dưới giá vốn?",
  finance: "Doanh thu trực tiếp đang tăng hay giảm, kênh nào đóng góp nhiều nhất?",
  settlement: "Sàn sẽ chuyển bao nhiêu tiền, và kỳ nào còn thiếu dữ liệu?",
  discounts: "Tiền giảm giá chiếm bao nhiêu và có ngày nào tăng bất thường?",
  logistics: "Tỷ lệ giao thành công và giao trễ có đang xấu đi không, nguyên nhân chính là gì?",
  customers: "Ai là khách chi tiêu nhiều nhất, và doanh thu có phụ thuộc vào vài khách không?",
  "spend-daily": "Chi tiêu trung bình mỗi khách đang tăng hay giảm?",
  "spend-monthly": "Chi tiêu trung bình mỗi khách theo tháng đang đi theo chiều nào?",
  cohorts: "Khách có quay lại không, và bao nhiêu khách đã rời đi?",
  loyalty: "Hạng thành viên nào mang lại doanh thu cao nhất?",
  "loyalty-history": "Khách có lên hạng hay xuống hạng theo thời gian không?",
  campaigns: "Voucher nào đang kéo đơn, và đánh đổi bao nhiêu tiền giảm?",
  products: "Sản phẩm nào bán chạy nhất và kênh nào đang dẫn đầu?",
  "product-sales": "Sản phẩm nào bán dưới giá vốn và cần xem lại giá?",
  ratings: "Danh mục nào được khách đánh giá nhiều và điểm có ổn định không?",
  "price-watch": "Sản phẩm nào đang bán lỗ so với giá vốn?",
  inventory: "Sản phẩm nào sắp hết hàng và cần nhập thêm?",
  eod: "Tồn kho cuối ngày có đủ để lên kế hoạch nhập hàng không?",
  "data-quality": "Ngày hoặc kênh nào thiếu dữ liệu, cần xử lý trước khi tin báo cáo?",
  quality: "Có bất thường nào cần kiểm tra ngay không?",
  streaming: "Luồng xử lý có ghi nhận đúng mọi đơn không: bao nhiêu sự kiện bị trùng, bao nhiêu bị từ chối, và số đơn đã giao theo ngày ra sao?",
};
const byChannel = new Set(["product-overview","finance","settlement","discounts","logistics","campaigns","products","product-sales","quality","ratings","data-quality"]);
const directOnly = new Set(["discounts","logistics","campaigns","quality","ratings"]);
const columns = {business_date:"Ngày nghiệp vụ",order_date:"Ngày đặt đơn",report_date:"Ngày dự kiến",channel:"Kênh",coverage_status:"Đầy đủ dữ liệu",data_as_of:"Cập nhật lúc",published_at:"Xuất báo cáo lúc",stock_observed_at:"Ghi nhận tồn lúc",partner_reported_net:"Đối soát sàn (₫)",direct_net_customer_amount:"Doanh thu direct (₫)",comparable_merchandise:"Giá trị hàng (₫)",eligible_orders:"Số đơn",units_sold:"Sản lượng",carrier:"Đơn vị vận chuyển",province:"Tỉnh",fetch_status:"Trạng thái tra cứu",shipment_status:"Trạng thái giao hàng",failure_reason:"Lý do không giao được",orders:"Số đơn",delivered:"Đã giao",terminal:"Đơn đã kết thúc",failed:"Giao lỗi",returned:"Hoàn về",customer_ref:"Mã khách (đã ẩn)",spend_rank:"Hạng",spend_proxy:"Chi tiêu, ước tính (₫)",product_id:"Mã sản phẩm",product_name:"Sản phẩm",warehouse_id:"Kho",stock_qty:"Tồn kho",best_sales_rank:"Hạng bán chạy",slow_sales_rank:"Hạng bán chậm",avg_rating:"Điểm trung bình",review_count:"Số đánh giá",merchandise_amount:"Tiền hàng (₫)",margin_proxy:"Biên ước tính (₫)",days_of_stock:"Số ngày tồn dự kiến",sell_through:"Tỷ lệ bán ra"};
const labels = {direct_web:"Web",direct_app:"Ứng dụng",lazada:"Lazada",shopee:"Shopee",tiktok:"TikTok",verified:"Đã xác minh",verified_snapshot:"Đã đối soát",partial_month_no_rank:"Tháng thiếu dữ liệu",not_found:"Không tìm thấy",success:"Thành công",failed:"Giao lỗi",running:"Đang chạy",sales_window_incomplete:"Thiếu ngày bán hàng",missing_opening_stock_and_receipts:"Thiếu tồn đầu kỳ và nhập hàng"};
Object.assign(columns,{category:"Danh mục",below_cost_lines:"Dòng bán dưới giá vốn",below_cost_units:"Số lượng bán dưới giá vốn",cost_observed_lines:"Dòng có giá vốn",valid_from:"Từ ngày",valid_to:"Đến ngày",is_current:"Đang áp dụng",loyalty_tier:"Hạng thành viên",capture_lag_seconds:"Độ trễ (giây)",policy_version:"Phiên bản chính sách"});
Object.assign(columns,{header_discount_amount:"Giảm giá trên đơn (₫)",item_discount_amount:"Giảm giá theo dòng (₫)",implied_partner_deduction:"Phí sàn khấu trừ (₫)",aov_merchandise:"Giá trị trung bình mỗi đơn (₫)"});
Object.assign(columns,{completed_orders:"Đơn đã giao",simulated_units:"Số lượng mô phỏng",simulated_merchandise_vnd:"Tiền hàng mô phỏng (₫)"});
Object.assign(columns,{attempt_n:"Số lần giao",base_price:"Giá gốc (₫)",campaign_id:"Mã chiến dịch",cost_price:"Giá vốn (₫)",customer_dimension_match_basis:"Cơ sở khớp khách hàng",duration_n:"Số đơn có thời gian giao",duration_seconds:"Thời gian giao (giây)",eligible_customers:"Khách đủ điều kiện",eta_n:"Số đơn có ngày dự kiến",excess_discount:"Giảm giá vượt mức (₫)",is_loss_making_catalog:"Lỗ theo giá danh mục",late_n:"Số đơn giao trễ",observed_through:"Theo dõi đến ngày",redelivery_n:"Số đơn giao lại",verified_days:"Số ngày đã xác minh",voucher_code:"Mã voucher",zero_quantity_lines:"Dòng số lượng 0",zero_shipping_without_freeship:"Phí ship 0 không freeship"});
Object.assign(columns,{avg_spend_proxy:"Chi tiêu trung bình mỗi khách (₫)",customers:"Số khách",net_customer_amount:"Doanh thu khách trả (₫)"});
Object.assign(labels,{web:"Web",app:"Ứng dụng",missing:"Thiếu file",checksum_mismatch:"File không khớp",unknown:"Không xác định"});
Object.assign(labels,{refused:"Khách từ chối",phone_off:"Không liên lạc được",not_at_home:"Không có người nhận",wrong_address:"Sai địa chỉ",cannot_locate:"Không tìm được địa chỉ",shopee:"Shopee",lazada:"Lazada",tiktok:"TikTok",ghn:"GHN",ghtk:"GHTK"});
Object.assign(labels,{delivered:"Đã giao",in_transit:"Đang vận chuyển",picked_up:"Đã lấy hàng",failed:"Giao lỗi",returned:"Hoàn về",unknown:"Chưa rõ trạng thái"});
Object.assign(labels,{bronze:"Hạng Đồng",silver:"Hạng Bạc",gold:"Hạng Vàng",platinum:"Hạng Bạch kim"});
const num = new Intl.NumberFormat("vi-VN", {maximumFractionDigits:2});
const timestamp = new Intl.DateTimeFormat("vi-VN", {timeZone:"Asia/Ho_Chi_Minh",dateStyle:"short",timeStyle:"short"});
function fmt(value) {
  if (value === null || value === undefined) return "—";
  if (typeof value === "boolean") return value ? "Có" : "Không";
  if (typeof value === "number") return num.format(value);
  if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value)) return value.split("-").reverse().join("/");
  if (typeof value === "string" && /^-?\d+\.\d+$/.test(value)) return num.format(Number(value));
  return typeof value === "string" ? value.split(", ").map(x=>labels[x] || x).join(", ") : String(value);
}
const paths = {
  finance:"M3 17h18M6 14v-3m6 3V6m6 8V3",
  logistics:"M2 5h13v12H2zM15 9h4l3 4v4h-7M6 21a2 2 0 1 0 0-4 2 2 0 0 0 0 4m12 0a2 2 0 1 0 0-4 2 2 0 0 0 0 4",
  customers:"M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2M9 11a4 4 0 1 0 0-8 4 4 0 0 0 0 8m13 10v-2a4 4 0 0 0-3-4m-2-12a4 4 0 0 1 0 8",
  products:"m12 2 9 5v10l-9 5-9-5V7zm0 10 9-5m-9 5L3 7m9 5v10",
  inventory:"M3 8 12 3l9 5v13H3zm4 13v-9h10v9m-10-4h10",
  marketplace:"M3 7h18l-2 5H5zM5 12v8h14v-8M9 20v-4h6v4",
  simulation:"M3 12h4l3-7 4 14 3-7h4",
  dataquality:"M12 3l8 3v6c0 5-3.5 8-8 9-4.5-1-8-4-8-9V6zm-3 9 2 2 4-4",
};
const primaryColumns = {
  finance:"business_date channel comparable_merchandise direct_net_customer_amount partner_reported_net eligible_orders",
  logistics:"order_date carrier province shipment_status failure_reason orders",
  "data-quality":"business_date channel coverage_status eligible_orders",
  products:"business_date channel product_name units_sold best_sales_rank slow_sales_rank",
  "product-sales":"business_date channel product_name units_sold merchandise_amount below_cost_lines",
  inventory:"business_date product_id stock_qty days_of_stock sell_through",
  customers:"business_date spend_rank customer_ref eligible_orders spend_proxy",
  campaigns:"business_date channel campaign_id voucher_code eligible_orders header_discount_amount",
  cohorts:"business_date customers repeat_count repeat_denominator inactive_count inactive_denominator",
  loyalty:"business_date loyalty_tier customers eligible_orders avg_spend_proxy",
  eod:"business_date product_id warehouse_id stock_qty capture_lag_seconds",
};
const metaColumns = new Set(["coverage_status","data_as_of","published_at","stock_observed_at"]);
const incomplete = new Set(["missing","checksum_missing","checksum_mismatch","retained_unverified","partial_month_no_rank","not_found_present"]);
let view = "finance", group = "finance", current = null, controller = null, allColumns = false;
let streamTab = "today"; // streaming page: "today" = one simulated day, "range" = any period grouped by day/week/month
Object.assign(columns,{repeat_count:"Khách mua lại",repeat_denominator:"Khách đủ 30 ngày theo dõi",inactive_count:"Khách rời bỏ",inactive_denominator:"Khách đủ 90 ngày theo dõi",days_of_stock_status:"Ghi chú dự báo",sell_through_status:"Ghi chú tỷ lệ bán"});
Object.assign(labels,{checksum_missing:"Thiếu file kiểm tra",retained_unverified:"Dữ liệu cũ chưa đối soát lại",not_found_present:"Có đơn không tìm thấy vận đơn",ghn:"GHN",ghtk:"GHTK"});
function button(label, id, callback, active) {
  const node = el("button", label);
  node.type = "button";
  node.dataset.view = id;
  if (active) node.setAttribute("aria-current", "page");
  node.addEventListener("click", callback);
  return node;
}
function navButton(key, label, names) {
  const node = button(label,key,()=>navigate(names[0]),false);
  const icon = document.createElementNS("http://www.w3.org/2000/svg","svg");
  icon.setAttribute("viewBox","0 0 24 24");icon.setAttribute("aria-hidden","true");
  const path = document.createElementNS(icon.namespaceURI,"path");
  for (const [k,v] of Object.entries({d:paths[key],fill:"none",stroke:"currentColor","stroke-width":"1.6","stroke-linecap":"round","stroke-linejoin":"round"})) path.setAttribute(k,v);
  icon.append(path);node.prepend(icon);
  return node;
}
function navigate(id) {
  view = id;
  group = Object.keys(groups).find(g => groups[g][1].includes(view));
  for (const node of $("nav").children) {
    if (node.dataset.view===group) node.setAttribute("aria-current","page");
    else node.removeAttribute("aria-current");
  }
  const subs = groups[group][1];
  if (id === "streaming") $("subnav").replaceChildren(
    button("Hôm nay", "stream-today", () => setStreamTab("today"), streamTab === "today"),
    button("Theo kỳ", "stream-range", () => setStreamTab("range"), streamTab === "range"));
  else $("subnav").replaceChildren(...(subs.length > 1 ? subs.map(key => button(pages[key][0], key, () => navigate(key), key === view)) : []));
  syncStreamUi();
  $("kicker").textContent = groups[group][0];
  $("title").textContent = pages[id][1];
  $("description").textContent = pages[id][2];
  $("question").textContent = "Câu hỏi chính: " + questions[id];
  $("origin").textContent = id === "streaming" ? "Đơn thật phát lại" : "Dữ liệu đã công bố";
  $("channel-field").hidden = !byChannel.has(view);
  $("carrier-field").hidden = view !== "logistics";
  for (const option of $("channel").options) {
    option.hidden = directOnly.has(view) && !["all","direct_web","direct_app"].includes(option.value);
  }
  $("end").disabled = view === "inventory";
  $("channel").value = "all";
  $("carrier").value = "all";
  $("scope").open = false;
  allColumns = false;
  load();
  syncLivePoll();
}
let livePoll = null;
// Only the one-day streaming view polls: it is the page where a new replayed batch should show up without a reload.
function syncLivePoll() {
  clearInterval(livePoll);
  livePoll = view === "streaming" && streamTab === "today" ? setInterval(refreshLive, 10000) : null;
}
async function refreshLive() {
  if (document.hidden || view !== "streaming" || streamTab !== "today") return;
  const target = view;
  try {
    const response = await fetch("/api/view/streaming", {cache: "no-store"});
    const result = await response.json();
    if (!response.ok || view !== target || streamTab !== "today") return;
    show(result);
  } catch { /* keep the last snapshot on screen; the next tick retries */ }
}
function syncStreamUi() {
  const streaming = view === "streaming";
  $("filters").hidden = streaming && streamTab === "today";
  $("grain-field").hidden = !(streaming && streamTab === "range");
}
function setStreamTab(tab) {
  if (streamTab === tab) return;
  streamTab = tab;
  navigate("streaming");
}
function card(label, value) {
  const node = el("article");
  node.className = "card";
  node.append(el("p",label),el("strong",fmt(value)));
  return node;
}
function localTime(value) {
  if (!value) return "—";
  const normalized = value.replace(/^([^ ]+) /,"$1T").replace(/ UTC$/,"Z");
  const parsed = new Date(normalized);
  return Number.isNaN(parsed.getTime()) ? value : timestamp.format(parsed) + " (VN)";
}
function showScope(payload) {
  // The scope box (coverage, export and load times) is no longer shown.
  $("scope").hidden = true;
  $("scope-details").replaceChildren();
  $("scope-status").replaceChildren();
}
function table(payload) {
  const preferred = primaryColumns[view]?.split(" ");
  const visible = allColumns ? payload.columns : (preferred || payload.columns.filter(c=>!metaColumns.has(c)));
  const fields = visible.filter(c=>payload.columns.includes(c));
  const cover = payload.columns.indexOf("coverage_status");
  const header = el("tr");
  for (const c of fields) {
    const th = el("th",columns[c]||c.replaceAll("_"," "));th.scope="col";
    if (/amount|price|orders|units|count|_n$|_rank|qty|vnd|^delivered$|^failed$|^returned$/.test(c)) th.classList.add("number");
    header.append(th);
  }
  $("headers").replaceChildren(header);
  $("rows").replaceChildren(...payload.rows.map(r=>{
    const row=el("tr");
    for (const [i,c] of fields.entries()) {
      const value=r[payload.columns.indexOf(c)];
      const cell=el("td",["data_as_of","published_at","stock_observed_at","valid_from","valid_to"].includes(c) ? localTime(value) : fmt(value));
      if (header.children[i].classList.contains("number")) cell.classList.add("number");
      if (["product_name","category","customer_ref","failure_reason"].includes(c)) cell.classList.add("text-wrap");
      if (i===0 && incomplete.has(r[cover])) {
        row.classList.add("exception");
        const note = el("span","●");note.className = "row-alert";note.title = fmt(r[cover]);
        note.setAttribute("aria-label",fmt(r[cover]));cell.append(note);
      }
      row.append(cell);
    }
    return row;
  }));
  $("toggle-columns").hidden = !payload.rows.length || fields.length===payload.columns.length && !allColumns;
  $("toggle-columns").textContent = allColumns ? "Bớt cột" : "Thêm cột";
  $("toggle-columns").setAttribute("aria-expanded", String(allColumns));
}
function svgEl(tag, attrs = {}, text) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
}
function trendChart(trend, labels, keyFmt) {
  // One grouped bar per series per business date. Scale is shared by all series of the chart.
  const W = 960, H = 300, left = 70, right = 14, top = 16, bottom = 40;
  const plotW = W - left - right, plotH = H - top - bottom;
  const values = trend.flatMap(row => row.slice(1).map(v => Number(v) || 0));
  const max = Math.max(1, ...values);
  const band = plotW / trend.length, k = labels.length, barW = Math.max(2, band * 0.7 / k);
  const scale = max >= 1e9 ? [1e9, " tỷ"] : [1, ""];
  const svg = svgEl("svg", {viewBox: `0 0 ${W} ${H}`, role: "img", class: "trend-chart",
    "aria-label": "Xu hướng theo ngày: " + labels.join(", ")});
  for (let i = 0; i <= 4; i++) {
    const v = max * i / 4, y = top + plotH - plotH * i / 4;
    svg.append(svgEl("line", {x1: left, x2: W - right, y1: y, y2: y, class: "grid"}));
    svg.append(svgEl("text", {x: left - 8, y: y + 5, "text-anchor": "end", class: "axis"}, num.format(v / scale[0]) + scale[1]));
  }
  const every = Math.max(1, Math.ceil(trend.length / 12));
  trend.forEach((row, i) => {
    const date = row[0], x0 = left + i * band + band * 0.15;
    labels.forEach((label, j) => {
      const value = Number(row[j + 1]) || 0, h = value / max * plotH;
      const rect = svgEl("rect", {x: x0 + j * barW, y: top + plotH - h, width: barW, height: h, class: "bar-s" + j});
      rect.append(svgEl("title", {}, `${keyFmt ? keyFmt.tip(date) : String(date).slice(0, 10)} · ${label}: ${fmt(value)}`));
      svg.append(rect);
    });
    if (i % every === 0 || i === trend.length - 1)
      svg.append(svgEl("text", {x: left + i * band + band / 2, y: H - 16, "text-anchor": "middle", class: "axis"},
        keyFmt ? keyFmt.axis(date) : String(date).slice(5, 10).split("-").reverse().join("/")));
  });
  const legend = el("p", "");
  legend.className = "legend";
  labels.forEach((label, j) => {
    const dot = el("span", "");
    dot.className = "dot bar-s" + j;
    legend.append(dot, document.createTextNode(" " + label + (j < k - 1 ? "    " : "")));
  });
  return [svg, legend];
}
// Rates use lines, spending uses a filled area, and money or order counts per day stay as columns.
const lineViews = new Set(["logistics"]);
const areaViews = new Set(["customer-overview"]);
function lineChart(trend, labels) {
  const W = 960, H = 300, left = 70, right = 14, top = 16, bottom = 40;
  const plotW = W - left - right, plotH = H - top - bottom;
  const series = labels.map((_, j) => trend.map(row => Number(row[j + 1]) || 0));
  const percent = labels.every(l => l.includes("(%)"));
  const all = series.flat();
  const lo = percent ? Math.max(0, Math.floor(Math.min(...all)) - 1) : 0;
  const max = percent ? Math.min(100, Math.ceil(Math.max(...all)) + 1) : Math.max(1, ...all);
  const scale = max >= 1e9 ? [1e9, " tỷ"] : [1, percent ? "%" : ""];
  const n = trend.length, step = n > 1 ? plotW / (n - 1) : 0;
  const X = i => left + i * step, Y = v => top + plotH - (v - lo) / (max - lo) * plotH;
  const svg = svgEl("svg", {viewBox: `0 0 ${W} ${H}`, role: "img", class: "trend-chart line-chart",
    "aria-label": "Xu hướng theo ngày: " + labels.join(", ")});
  for (let i = 0; i <= 4; i++) {
    const v = lo + (max - lo) * i / 4, y = top + plotH - plotH * i / 4;
    svg.append(svgEl("line", {x1: left, x2: W - right, y1: y, y2: y, class: "grid"}));
    svg.append(svgEl("text", {x: left - 8, y: y + 5, "text-anchor": "end", class: "axis"}, num.format(Math.round(v * 10) / 10 / scale[0]) + scale[1]));
  }
  series.forEach((vals, j) => {
    const pts = vals.map((v, i) => [X(i), Y(v)]);
    const d = pts.map(([x, y], i) => (i ? "L" : "M") + x.toFixed(1) + " " + y.toFixed(1)).join(" ");
    if (series.length === 1 && n && !percent) svg.append(svgEl("path", {d: d + ` L${X(n - 1)} ${top + plotH} L${left} ${top + plotH} Z`, class: "area-s0"}));
    svg.append(svgEl("path", {d, class: "line-s" + j, "stroke-width": 3}));
    pts.forEach(([x, y], i) => {
      const dot = svgEl("circle", {cx: x, cy: y, r: 4, class: "dotp bar-s" + j});
      dot.append(svgEl("title", {}, `${String(trend[i][0]).slice(0, 10)} · ${labels[j]}: ${fmt(vals[i])}`));
      svg.append(dot);
    });
  });
  const every = Math.max(1, Math.ceil(n / 12));
  trend.forEach((row, i) => {
    if (i % every === 0 || i === n - 1)
      svg.append(svgEl("text", {x: X(i), y: H - 16, "text-anchor": "middle", class: "axis"},
        String(row[0]).slice(5, 10).split("-").reverse().join("/")));
  });
  const legend = el("p", ""); legend.className = "legend";
  labels.forEach((label, j) => { const dot = el("span", ""); dot.className = "dot bar-s" + j; legend.append(dot, document.createTextNode(" " + label + (j < labels.length - 1 ? "    " : ""))); });
  return [svg, legend];
}
function regroup(trend, grain) {
  // Sum daily rows into calendar weeks (Monday start) or months; rows keep the first day of their bucket.
  if (grain === "day") return trend;
  const buckets = new Map();
  for (const row of trend) {
    const day = new Date(String(row[0]).slice(0, 10) + "T00:00:00Z");
    let key;
    if (grain === "week") { day.setUTCDate(day.getUTCDate() - ((day.getUTCDay() + 6) % 7)); key = day.toISOString().slice(0, 10); }
    else key = String(row[0]).slice(0, 7) + "-01";
    const acc = buckets.get(key) || [key, ...row.slice(1).map(() => 0)];
    row.slice(1).forEach((v, j) => { acc[j + 1] += Number(v) || 0; });
    buckets.set(key, acc);
  }
  return [...buckets.values()].sort((a, b) => (a[0] < b[0] ? -1 : 1));
}
const shortDate = d => String(d).slice(5, 10).split("-").reverse().join("/");
const grainFormats = {
  day: null,
  week: {axis: d => "T " + shortDate(d), tip: d => "Tuần từ " + shortDate(d)},
  month: {axis: d => String(d).slice(5, 7) + "/" + String(d).slice(0, 4), tip: d => "Tháng " + String(d).slice(5, 7) + "/" + String(d).slice(0, 4)},
};
function trendSection(payload) {
  const section = $("trend");
  const streamDay = view === "streaming" && streamTab === "today";
  const grain = view === "streaming" ? $("grain").value : "day";
  const ready = payload.trend?.length && payload.trend_labels?.length && !streamDay;
  section.hidden = !ready;
  $("workspace").classList.toggle("has-trend", Boolean(ready));
  if (!ready) return section.replaceChildren();
  const line = lineViews.has(view) || areaViews.has(view);
  const note = lineViews.has(view) ? "Đường theo từng ngày trong khoảng đã chọn. Di chuột vào điểm để xem số liệu."
    : areaViews.has(view) ? "Vùng theo từng ngày trong khoảng đã chọn. Di chuột vào điểm để xem số liệu."
    : view === "streaming" ? "Mỗi cột là số đơn đã giao " + ({day: "của một ngày", week: "của một tuần (từ thứ Hai)", month: "của một tháng"})[grain] + " trong tháng 6/2026, theo thời điểm tạo đơn. Ngày chưa có cột là chưa được nạp."
    : "Mỗi cột là tổng của một ngày trong khoảng đã chọn. Di chuột vào cột để xem số liệu.";
  section.replaceChildren(el("h2", "Xu hướng theo ngày"), el("p", note),
    ...(line ? lineChart(payload.trend, payload.trend_labels) : trendChart(regroup(payload.trend, grain), payload.trend_labels, grainFormats[grain])));
}
function categoryBars(points) {
  // Ranked bars on one hue: each category's merchandise amount in the period on screen; the label gives its share of the total.
  const items = points.map(([k, v]) => ({k, v: Number(v) || 0})).filter(x => x.v > 0).sort((a, b) => b.v - a.v);
  const total = items.reduce((s, x) => s + x.v, 0) || 1, max = Math.max(1, ...items.map(x => x.v));
  return items.map(({k, v}) => {
    const share = num.format(100 * v / total) + "%";
    const row = el("div"); row.className = "bar-row"; row.title = `${fmt(k)}: ${fmt(Math.round(v))} ₫ (${share})`;
    const label = el("div"); label.className = "bar-label";
    label.append(el("span", fmt(k)), el("strong", fmt(Math.round(v)) + " ₫ · " + share));
    const meter = el("meter"); meter.min = 0; meter.max = max; meter.value = v;
    meter.setAttribute("aria-label", `${fmt(k)}: ${fmt(Math.round(v))} ₫, ${share}`);
    row.append(label, meter);
    return row;
  });
}
function gaugeChart(points) {
  // One half-ring per carrier; the filled arc length is the success rate.
  const W = 960, H = 220, r = 110, cy = 170, n = points.length;
  const svg = svgEl("svg", {viewBox: `0 0 ${W} ${H}`, role: "img", class: "gauge-svg",
    "aria-label": "Tỷ lệ giao thành công: " + points.map(([k, v]) => fmt(k) + " " + num.format(Number(v) || 0) + "%").join(", ")});
  points.forEach(([key, value], i) => {
    const cx = W / (n + 1) * (i + 1), pct = Math.max(0, Math.min(100, Number(value) || 0));
    const theta = Math.PI - Math.PI * pct / 100;
    const ex = cx + r * Math.cos(theta), ey = cy - r * Math.sin(theta);
    svg.append(svgEl("path", {d: `M ${cx - r} ${cy} A ${r} ${r} 0 0 1 ${cx + r} ${cy}`, class: "gauge-bg"}));
    if (pct > 0) svg.append(svgEl("path", {d: `M ${cx - r} ${cy} A ${r} ${r} 0 0 1 ${ex} ${ey}`, class: "gauge-fg"}));
    svg.append(svgEl("text", {x: cx, y: cy - 10, "text-anchor": "middle", class: "gauge-value"}, num.format(pct) + "%"));
    svg.append(svgEl("text", {x: cx, y: cy + 30, "text-anchor": "middle", class: "gauge-name"}, fmt(key)));
  });
  return svg;
}
function donutChart(points) {
  const total = points.reduce((sum, x) => sum + (Number(x[1]) || 0), 0) || 1;
  const c = 100, r = 84, inner = 52;
  const svg = svgEl("svg", {viewBox: "0 0 200 200", role: "img", class: "donut-svg",
    "aria-label": "Tỷ trọng: " + points.map(x => fmt(x[0]) + " " + num.format(100 * (Number(x[1]) || 0) / total) + "%").join(", ")});
  const at = (a, rad) => [c + rad * Math.cos(a), c + rad * Math.sin(a)];
  let angle = -Math.PI / 2;
  points.forEach(([key, value], i) => {
    const share = (Number(value) || 0) / total;
    if (share <= 0) return;
    const span = Math.min(share, 0.9999) * 2 * Math.PI, end = angle + span;
    const large = span > Math.PI ? 1 : 0;
    const [x1, y1] = at(angle, r), [x2, y2] = at(end, r), [x3, y3] = at(end, inner), [x4, y4] = at(angle, inner);
    const path = svgEl("path", {d: `M${x1} ${y1} A${r} ${r} 0 ${large} 1 ${x2} ${y2} L${x3} ${y3} A${inner} ${inner} 0 ${large} 0 ${x4} ${y4} Z`, class: "donut-s" + (i % 6)});
    path.append(svgEl("title", {}, `${fmt(key)}: ${fmt(value)} (${num.format(100 * share)}%)`));
    svg.append(path);
    angle = end;
  });
  const legend = el("ul"); legend.className = "donut-legend";
  points.forEach(([key, value], i) => {
    const li = el("li"); const name = el("span", "");
    const dot = el("span", ""); dot.className = "dot bar-s" + (i % 6);
    name.append(dot, document.createTextNode(" " + fmt(key)));
    li.append(name, el("small", fmt(value) + " · " + num.format(100 * (Number(value) || 0) / total) + "%"));
    legend.append(li);
  });
  const wrap = el("div"); wrap.className = "donut-wrap";
  wrap.append(svg, legend);
  return wrap;
}
function barsBody(points, max, ranked, scope) {
  return points.map(([key, value, n, sc]) => {
    const row = el("div"); row.className = "bar-row";
    const keyText = ranked && !/^\d{4}-\d{2}-\d{2}/.test(String(key)) ? String(key) : fmt(key);
    const label = el("div"); label.className = "bar-label"; label.append(el("span", keyText), el("strong", fmt(value)));
    const meter = el("meter"); meter.min = 0; meter.max = max; meter.value = Number(value) || 0; meter.setAttribute("aria-label", fmt(key) + ": " + fmt(value));
    row.append(label, meter);
    if (n < sc) row.append(el("small", n + "/" + sc + " ngày có giá trị"));
    return row;
  });
}
// Pages without a date series get a Top 10 bar chart from the rows on screen (label column, value column, title).
const rankConfig = {
  inventory: ["product_id", "stock_qty", "Tồn kho theo sản phẩm"],
  eod: ["product_id", "stock_qty", "Tồn cuối ngày theo sản phẩm"],
  products: ["product_name", "units_sold", "Sản lượng theo sản phẩm"],
  "product-sales": ["product_name", "merchandise_amount", "Tiền hàng theo sản phẩm (₫)"],
  ratings: ["category", "review_count", "Số đánh giá theo danh mục"],
  "price-watch": ["product_name", "cost_price", "Giá vốn theo sản phẩm (₫)"],
  customers: ["customer_ref", "spend_proxy", "Chi tiêu theo khách (₫, ước tính)"],
  cohorts: ["business_date", "customers", "Số khách theo ngày"],
  loyalty: ["loyalty_tier", "customers", "Số khách theo hạng"],
  "spend-monthly": ["business_date", "avg_spend_proxy", "Chi tiêu trung bình theo tháng (₫)"],
  "product-overview": ["product_id", "below_cost_units", "Top 10 sản phẩm bán dưới giá vốn"],
};
function rankPoints(payload) {
  const [labelCol, valueCol] = rankConfig[view];
  const li = payload.columns.indexOf(labelCol), vi = payload.columns.indexOf(valueCol);
  if (li < 0 || vi < 0) return [];
  // Source product names are synthetic and hard to read, so products are labelled by category and product code.
  const ci = payload.columns.indexOf("category"), pi = payload.columns.indexOf("product_id");
  const labelOf = r => (labelCol === "product_name" || labelCol === "product_id") && ci >= 0 && pi >= 0 ? `${r[ci]} · mã ${r[pi]}` : r[li];
  return payload.rows.map(r=>[labelOf(r), r[vi]]).filter(x=>Number(x[1])>0)
    .sort((a,b)=>Number(b[1])-Number(a[1])).slice(0,10).map(([k,v])=>[k,v,1,1]);
}
// Insight sentences are computed from the data on screen, so the director reads a conclusion, not only a chart.

const chartTitles = {
  "customer-overview": ["Chi tiêu theo hạng thành viên (₫, ước tính)", "Doanh thu tập trung vào hạng nào, và có bao nhiêu khách mỗi hạng"],
  "product-overview": ["Tiền hàng theo danh mục (₫)", "Sắp xếp từ cao xuống thấp · % là tỷ trọng trên tổng tiền hàng trong kỳ đang xem"],
};
const donutTitles = {
  finance: ["Giá trị hàng theo kênh", "₫ · trước hoàn tiền và phí sàn · cơ cấu giữa các kênh"],
  logistics: ["Trạng thái giao hàng", "Số đơn trong kỳ theo trạng thái cuối cùng quan sát được"],
  "data-quality": ["Tình trạng file theo ngày và kênh", "Số lượt ngày × kênh trong kỳ đang xem"],
};
function chart(payload) {
  const ranked = Object.prototype.hasOwnProperty.call(rankConfig, view);
  const flow = view === "streaming" && streamTab === "today" && payload.flow?.length;
  const coverage = view === "data-quality" && payload.summary?.length;
  let main = null, extra = null; // {heading, sub, nodes}
  if (flow) {
    main = {heading: "Từ đơn nhận vào đến đơn đã giao", sub: "Số sự kiện ở từng bước của lần phát lại",
      nodes: barsBody(payload.flow.map(([k,v])=>[k,v,1,1]), Math.max(1,...payload.flow.map(x=>Number(x[1])||0)), false)};
  } else if (coverage) {
    const points = payload.summary.map(([k,v])=>[k,v,1,1]);
    main = {heading: donutTitles["data-quality"][0], sub: donutTitles["data-quality"][1],
      nodes: barsBody(points, Math.max(1,...points.map(x=>Number(x[1])||0)), false)};
  } else if (view === "finance") {
    const points = payload.chart.map(([k,v])=>[k,v,1,1]);
    main = {heading: donutTitles[view][0], sub: donutTitles[view][1],
      nodes: barsBody(points, Math.max(1,...points.map(x=>Number(x[1])||0)), false)};
    const sales = (payload.partner || []).map(([k,v])=>[k,v,1,1]);
    if (sales.length) extra = {heading: "Đối soát sàn theo kênh (₫)", sub: "Doanh thu sàn báo cáo trong kỳ đang xem, đã trừ phí sàn",
      nodes: barsBody(sales, Math.max(1,...sales.map(x=>Number(x[1])||0)), false)};
  } else if (view === "logistics") {
    const reasons = (payload.reasons || []).map(([k,v])=>[k,v]);
    const rates = (payload.carriers || []).map(([k,v])=>[k,v]);
    main = {heading: "Lý do giao không thành công", sub: "Số đơn giao lỗi theo lý do, trong kỳ đang xem",
      nodes: [donutChart(reasons)]};
    if (rates.length) extra = {heading: "Tỷ lệ giao thành công theo đơn vị vận chuyển", sub: "Phần trăm đơn giao thành công trong kỳ đang xem",
      nodes: [gaugeChart(rates)]};
  } else if (view === "inventory") {
    const points = rankPoints(payload);
    main = {heading: rankConfig[view][2], sub: "Top 10 trong " + payload.rows.length + " dòng đang xem",
      nodes: barsBody(points, Math.max(1,...points.map(x=>Number(x[1])||0)), true)};
  } else if (view === "customer-overview") {
    const spend = payload.chart.map(([k,v])=>[k,v,1,1]), people = payload.chart.map(([k,,n])=>[k,n,1,1]);
    main = {heading: chartTitles[view][0], sub: chartTitles[view][1], nodes: barsBody(spend, Math.max(1,...spend.map(x=>Number(x[1])||0)), false)};
    extra = {heading: "Số khách theo hạng thành viên", sub: "Khách có đơn trong kỳ đang xem",
      nodes: barsBody(people, Math.max(1,...people.map(x=>Number(x[1])||0)), false)};
  } else if (view === "product-overview") {
    main = {heading: chartTitles[view][0], sub: chartTitles[view][1], nodes: categoryBars(payload.chart.map(([k,v])=>[k,v]))};
    const points = rankPoints(payload);
    if (points.length) extra = {heading: rankConfig[view][2], sub: "Số đơn vị bán dưới giá vốn, top 10 trong kỳ đang xem",
      nodes: barsBody(points, Math.max(1,...points.map(x=>Number(x[1])||0)), true)};
  } else {
    const points = ranked ? rankPoints(payload) : payload.chart;
    if (points.length) main = {heading: ranked ? rankConfig[view][2] : "Giá trị hàng theo kênh",
      sub: ranked ? "Top 10 trong " + payload.rows.length + " dòng đang xem" : "₫ · trước hoàn tiền và phí sàn",
      nodes: barsBody(points, Math.max(1,...points.map(x=>Number(x[1])||0)), ranked)};
  }
  for (const [id, part] of [["chart", main], ["chart2", extra]]) {
    const section = $(id);
    section.hidden = !part;
    if (part) section.replaceChildren(el("h2", part.heading), el("p", part.sub), ...part.nodes);
  }
  $("workspace").classList.toggle("has-chart", Boolean(main));
}
function notice(value="",error=false) {
  $("message").textContent=value;
  $("message").hidden=!value;
  $("message").classList.toggle("error",error);
}
function show(payload) {
  if (view === "streaming" && streamTab === "today" && payload.start !== payload.end) {
    // Default range ends on the latest simulated day; ask again for that single day.
    load({start: payload.end, end: payload.end});
    return;
  }
  current = payload;
  $("start").value = payload.start;
  $("end").value = payload.end;
  $("channel").value = payload.channel;
  $("carrier").value = payload.carrier;
  let metrics = payload.summary.filter(([label])=>label!=="Độ phủ");
  if (view === "logistics" && metrics.length) {
    const values = metrics.map(x=>x[1]);
    const percent = (n,d) => d ? num.format(100*n/d) + "%" : null;
    metrics = [metrics[0],["Giao thành công",percent(values[1],values[2])],["Giao lỗi hoặc hoàn về",values[2] ? percent(values[2]-values[1],values[2]) : null],["Giao trễ",percent(values[3],values[4])],["Phải giao lại",percent(values[5],values[6])]];
  }
  if (view === "finance") {
    const titles = ["Doanh thu trực tiếp (₫) · FIN02", "Đối soát sàn (₫) · FIN05"];
    metrics = metrics.map(([label,value],i) => [titles[i] ?? label, value]);
  }
  $("cards").replaceChildren(...metrics.map(([label,value])=>card(label,value)));
  showScope(payload);
  const updated = $("updated");
  const stamps = view === "streaming" ? payload.rows.map(r=>r[payload.columns.indexOf("published_at")]).filter(Boolean).sort() : [];
  updated.textContent = stamps.length ? "Cập nhật lúc: " + localTime(stamps.at(-1)) : "";
  updated.hidden = !stamps.length;
  chart(payload);
  trendSection(payload);
  $("detail").hidden = false;
  $("detail").open = false;
  $("detail").dataset.loadedView = view;
  $("range").textContent = fmt(payload.start)+" – "+fmt(payload.end)+" · "+payload.rows.length+" dòng";
  table(payload);
  $("prev").disabled = payload.page===1;
  $("next").disabled = !payload.has_next;
  $("download").disabled = !payload.rows.length;
  $("page").textContent = "Trang "+payload.page;
  notice(payload.cache?.stale ? "Đang hiển thị số liệu đã tải gần nhất; chưa tải được số liệu mới."
    : payload.rows.length ? "" : "Không có dữ liệu trong bộ lọc này.");
}
async function load(params={}) {
  controller?.abort();
  const request = new AbortController();controller=request;
  const target = view;
  current = null;
  $("cards").replaceChildren();
  for (const id of ["detail","chart","chart2","trend","scope","updated"]) $(id).hidden=true;
  $("workspace").classList.remove("has-chart");
  notice();
  const loading=setTimeout(()=>{if(controller===request)notice("Đang tải dữ liệu…");},180);
  try {
    const path="/api/view/"+target+"?"+new URLSearchParams(params);
    const response=await fetch(path,{signal:request.signal});
    const result=await response.json();
    if (!response.ok) throw new Error(result.error || "Chưa tải được dữ liệu. Vui lòng thử lại.");
    if (controller!==request) return;
    show(result);
  } catch (error) {
    if (controller!==request||error.name==="AbortError") return;
    notice(error.message,true);
  } finally { clearTimeout(loading); }
}
$("filters").addEventListener("submit",event=>{
  event.preventDefault();
  load({start:$("start").value,end:view==="inventory"?$("start").value:$("end").value,channel:byChannel.has(view)?$("channel").value:"all",carrier:view==="logistics"?$("carrier").value:"all"});
});
$("grain").addEventListener("change",()=>{if(current&&view==="streaming")trendSection(current);});
$("toggle-columns").addEventListener("click",()=>{if(current){allColumns=!allColumns;table(current);}});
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
$("nav").replaceChildren(...Object.entries(groups).map(([key,[label,names]])=>navButton(key,label,names)));
const requested = new URLSearchParams(location.search).get("view");
const knownViews = Object.values(groups).flatMap(([, names]) => names);
navigate(knownViews.includes(requested) ? requested : "finance");
