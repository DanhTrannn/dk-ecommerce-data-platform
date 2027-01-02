"""Combine Vietnamese domain notes with the current Python syntax tree."""

import ast
import json
from pathlib import Path

CONTENT = Path(__file__).resolve().parent / "content"
PURPOSES = json.loads((CONTENT / "purposes.json").read_text(encoding="utf-8"))
GUIDES = json.loads((CONTENT / "guides.json").read_text(encoding="utf-8"))
PARAMETERS = json.loads((CONTENT / "parameters.json").read_text(encoding="utf-8"))
RESULTS = {
    "AdminProductResponse": "thông tin sản phẩm cho quản trị viên",
    "AvailableCouponListResponse": "danh sách mã giảm giá đủ điều kiện",
    "CartResponse": "giỏ hàng sau thao tác, gồm các dòng hàng và tổng tiền",
    "CatalogFacetsResponse": "các giá trị dùng để lọc danh mục",
    "CheckoutQuoteResponse": "báo giá gồm tiền hàng, giảm giá, phí giao và tổng thanh toán",
    "CheckoutResultResponse": "mã đơn, trạng thái đơn, kết quả thanh toán và các khoản tiền",
    "CouponResponse": "thông tin mã giảm giá",
    "CustomerResponse": "thông tin tài khoản trả cho ứng dụng",
    "CustomerReviewResponse": "đánh giá của khách",
    "InboundReceiptDetailResponse": "chi tiết phiếu nhập kho",
    "OrderDetailResponse": "chi tiết một đơn hàng",
    "OrderListResponse": "danh sách đơn hàng",
    "OrderTransitionResponse": "kết quả chuyển trạng thái đơn hàng",
    "ProductAvailabilityResponse": "tình trạng còn hàng của sản phẩm",
    "ProductDetailResponse": "sản phẩm và các biến thể",
    "ProductListResponse": "trang kết quả tìm sản phẩm",
    "ReinstateCodResponse": "kết quả mở lại quyền thanh toán khi nhận hàng",
    "ReturnRequestDetailResponse": "chi tiết yêu cầu trả hàng",
    "ReturnRequestListResponse": "danh sách yêu cầu trả hàng",
    "ReviewListResponse": "danh sách đánh giá",
    "WishlistResponse": "danh sách sản phẩm yêu thích",
    "Response": "phản hồi HTTP", "JSONResponse": "phản hồi HTTP dạng JSON",
    "bool": "True nếu điều kiện đúng, False nếu không",
    "pl.DataFrame": "bảng dữ liệu Polars", "pl.Series": "một cột dữ liệu Polars",
    "pa.Table": "bảng dữ liệu Arrow", "str": "chuỗi ký tự", "int": "số nguyên",
    "float": "số thực", "dict": "dữ liệu dạng khóa và giá trị",
}

EFFECTS = {
    "session.commit": "Lưu các thay đổi của giao dịch vào cơ sở dữ liệu.",
    "connection.commit": "Lưu các thay đổi của giao dịch vào cơ sở dữ liệu.",
    "session.rollback": "Hủy các thay đổi chưa được xác nhận khi có lỗi.",
    "session.close": "Đóng phiên để trả kết nối về cho hệ thống.",
    "db.flush": "Gửi thay đổi xuống cơ sở dữ liệu trong giao dịch hiện tại.",
    "db.refresh": "Đọc lại bản ghi để lấy các giá trị mới nhất.",
    "db.delete": "Đánh dấu bản ghi cần xóa trong giao dịch.",
    "db.add": "Đưa bản ghi vào phiên làm việc để lưu cùng giao dịch.",
    "st.error": "Hiển thị thông báo lỗi cho người dùng.",
    "st.rerun": "Tải lại màn hình để hiển thị trạng thái mới.",
    "st.success": "Thông báo thao tác đã thành công.",
    "st.warning": "Hiển thị cảnh báo cho người dùng.",
}


def inputs(key, fn):
    """Keep argument names, type hints, default values and injected dependencies."""
    args = fn.args
    positional = args.posonlyargs + args.args
    defaults = [None] * (len(positional) - len(args.defaults)) + args.defaults
    pairs = list(zip(positional, defaults))
    if args.vararg:
        pairs.append((args.vararg, None))
    pairs.extend(zip(args.kwonlyargs, args.kw_defaults))
    if args.kwarg:
        pairs.append((args.kwarg, None))
    result = []
    for arg, default in pairs:
        if arg.arg in ("self", "cls"):
            continue
        hint = PARAMETERS.get(arg.arg, "")
        if key == "tasks.oltp.maintain" and arg.arg == "full_load":
            hint += ", None chọn tất cả"
        if key.startswith("tools.codegraph.") and arg.arg == "lines":
            hint = "các dòng mã nguồn của tệp"
        if key == "tools.codegraph.walkthroughs.apply_guide" and arg.arg == "output":
            hint = "mô tả kết quả của thành phần đang đọc"
        if arg.arg == "table":
            hint = "tên bảng" if key.startswith("tasks.oltp.") else "bảng cần xử lý"
        if key.endswith("postgres.source_query") and arg.arg == "keys":
            hint = "bật để tạo điều kiện lọc theo khóa chính"
        if arg.arg == "table" and key.startswith("lakehouse.oltp."):
            hint = "cấu hình TableSpec của bảng"
        if arg.arg == "ids" and not key.startswith("datagen."):
            hint = "các mã định danh"
        if arg.arg == "cursor" and key.startswith("lakehouse."):
            hint = "đối tượng thực thi truy vấn"
        if arg.arg == "reference" and key.startswith("tasks.dbt."):
            hint = "chọn nhóm tham chiếu, giao dịch hoặc cả hai"
        if arg.arg == "size" and key.startswith("platform_app.api.modules.catalog."):
            hint = "các cỡ sản phẩm cần lọc"
        name = ast.unparse(arg)
        if arg == args.vararg:
            name = "*" + name
        if arg == args.kwarg:
            name = "**" + name
        if default is not None:
            name += " = " + ast.unparse(default)
            if isinstance(default, ast.Call) and ast.unparse(default.func) == "Depends" and default.args:
                hint = PURPOSES.get("platform_app.api.db.deps." + ast.unparse(default.args[0]), hint)
        result.append([name, hint])
    return result


def body_nodes(fn):
    """Iterate in source order without borrowing results from nested definitions."""
    for stmt in fn.body:
        pending = [stmt]
        while pending:
            node = pending.pop()
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
                continue
            yield node
            pending.extend(reversed(list(ast.iter_child_nodes(node))))


def expression(node):
    """Show a short expression, preserving a link to the full line for large objects."""
    if isinstance(node, ast.Dict):
        fields = [str(k.value) for k in node.keys if isinstance(k, ast.Constant)]
        if fields:
            return "các trường " + ", ".join(fields[:8]) + ("…" if len(fields) > 8 else "")
    text = ast.unparse(node)
    if len(text) > 100 and isinstance(node, ast.Call):
        text = ast.unparse(node.func) + "(…)"
    return text if len(text) <= 100 else text[:97] + "…"


def output(key, fn, body):
    """Distinguish yielded items, explicit returns, context managers and side effects."""
    returns = [item for item in body if isinstance(item, ast.Return)]
    yields = [item for item in body if isinstance(item, (ast.Yield, ast.YieldFrom))]
    if yields:
        if any(ast.unparse(d).endswith("contextmanager") for d in fn.decorator_list):
            return "Ngữ cảnh dùng với with. Mã sau yield xử lý khi thoát khối."
        return "Phát lần lượt qua yield — " + ", ".join(dict.fromkeys(
            expression(item.value) if item.value else "None" for item in yields))
    if not any(item.value is not None for item in returns):
        if isinstance(fn.body[-1], ast.Raise):
            return "Kết thúc bằng ngoại lệ."
        return "None. Hàm không trả dữ liệu cho nơi gọi."
    values = list(dict.fromkeys(expression(item.value) if item.value else "None" for item in returns))
    if key.startswith("datagen.cli.") and fn.returns and ast.unparse(fn.returns) == "int":
        return "Mã thoát của lệnh. 0 là thành công, khác 0 báo lỗi."
    if values == ["self"]:
        return "Chính đối tượng hiện tại sau khi kiểm tra."
    if values == ["value"] and "presets." in key:
        return "Giá trị đầu vào sau khi vượt qua các kiểm tra."
    if fn.returns:
        result = ast.unparse(fn.returns).strip("'")
        if result in RESULTS:
            label = RESULTS[result]
            if result in ("int", "float", "str", "bool") and len(values) <= 3:
                label += " — " + " hoặc ".join(values)
            return result + " · " + label
        if len(values) == 1 and len(values[0]) < 55 and not values[0].startswith(result + "("):
            result += " — " + values[0]
        return result
    return " hoặc ".join(values[:4]) + ("… (xem các nhánh trả về)" if len(values) > 4 else "")


def step_ranges(last_line, lines, starts, path=""):
    """Extend each step to the next boundary without selecting blank separator lines."""
    openers = {
        "else:", "try:", "finally:",
        "SELECT", "CASE", "UNION ALL",
        "db.add(", "session.add(", "TableSpec(", "dict(", "response.set_cookie(", "if (",
    }
    boundaries = []
    for start, text in starts:
        if boundaries:
            previous = boundaries[-1][0]
            while start > previous + 1:
                prev = lines[start - 2].strip()
                if prev in openers or (path.endswith(".py") and prev.startswith(("except ", "except:", "@"))):
                    start -= 1
                else:
                    break
        boundaries.append((start, text))
    comment_prefix = (
        ("//",) if path.endswith(".js")
        else ("--",) if path.endswith(".sql")
        else () if path.endswith((".html", ".json", ".csv"))
        else ("#",)
    )
    steps = []
    for index, (start, text) in enumerate(boundaries):
        end = boundaries[index + 1][0] - 1 if index + 1 < len(boundaries) else last_line
        while end > start and (
            not lines[end - 1].strip()
            or (comment_prefix and lines[end - 1].lstrip().startswith(comment_prefix))
        ):
            end -= 1
        steps.append([start, end, text.rstrip(".") + "."])
    return steps


def block_summary(stmt, calls):
    """Describe an operation without showing Python expressions in the explanation."""
    if isinstance(stmt, ast.If):
        first = stmt.body[0]
        if isinstance(first, ast.Raise) and isinstance(first.exc, ast.Call):
            for arg in first.exc.args:
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    message = arg.value.split(";")[0].strip().rstrip(".")
                    if any(ord(char) > 127 for char in message) and len(message) < 150:
                        if message.startswith("Không tìm thấy "):
                            subject = message.removeprefix("Không tìm thấy ").replace("coupon", "mã giảm giá")
                            return f"Tìm {subject} và dừng nếu không có kết quả."
                        if message.startswith(("Chỉ ", "Cần ", "Mỗi ", "Yêu cầu ")) or " phải " in message:
                            return message + "."
                        if message.startswith(("Không có ", "Không nhận ", "Đang ", "Thiếu ", "Chưa ")):
                            return "Dừng nếu " + message[0].lower() + message[1:] + "."
                        if message.startswith("Không "):
                            return message + "."
                        return "Dừng và báo lỗi “" + message + "”."
            cause = calls.get(first.lineno)
            if cause:
                return cause
    if isinstance(stmt, (ast.For, ast.AsyncFor)):
        operations = [text for line, text in calls.items() if stmt.lineno <= line <= stmt.end_lineno]
        if len(operations) == 1:
            action = operations[0]
            return "Với từng phần tử, " + action[0].lower() + action[1:]
    if isinstance(stmt, (ast.Yield, ast.YieldFrom)):
        return "Chuyển từng phần kết quả cho bên đọc để xử lý dần."
    value = getattr(stmt, "value", None)
    if isinstance(value, ast.Await):
        value = value.value
    if isinstance(value, ast.Call):
        if value.lineno in calls:
            return calls[value.lineno]
        method = ast.unparse(value.func)
        if method in EFFECTS:
            return EFFECTS[method]
        if method.endswith((".scalar_one_or_none", ".scalar_one", ".first")):
            return "Tra một bản ghi theo điều kiện tìm kiếm."
        if method.endswith((".all", ".fetchall")):
            return "Lấy các bản ghi thỏa điều kiện truy vấn."
    return ""


def automatic_steps(fn, body, calls, purpose):
    """Group related statements around recognizable operations and keep calls intact."""
    first = fn.body[1] if ast.get_docstring(fn) is not None and len(fn.body) > 1 else fn.body[0]
    steps = []
    covered = 0
    for stmt in body:
        if not isinstance(stmt, (ast.stmt, ast.Yield, ast.YieldFrom)) or stmt.lineno <= covered:
            continue
        text = block_summary(stmt, calls)
        if not text:
            continue
        covered = stmt.end_lineno
        if isinstance(stmt, ast.If):
            covered = stmt.body[0].end_lineno
        if steps and steps[-1][1] == text:
            continue
        if steps and isinstance(stmt, ast.If) and steps[-1][1].startswith("Tra một bản ghi"):
            line, _ = steps.pop()
            steps.append((line, text))
        else:
            steps.append((stmt.lineno, text))
    if not steps:
        return [(first.lineno, purpose)]
    if not isinstance(first, ast.FunctionDef):
        steps[0] = (first.lineno, steps[0][1])
    return steps


def guide_steps(start, last_line, lines, guide, key):
    """Find authored step markers in order inside the selected source range."""
    starts = []
    if "summary" in guide:
        return [(start, guide["summary"])]
    for marker, text in guide["steps"].items():
        if marker.startswith("^") and marker.endswith("$"):
            target = marker[1:-1]
            line = next((i for i in range(start, last_line + 1) if lines[i - 1] == target), None)
        elif marker.startswith("^"):
            target = marker[1:]
            line = next((i for i in range(start, last_line + 1) if lines[i - 1].startswith(target)), None)
        elif marker.endswith("$"):
            target = marker[:-1]
            line = next((i for i in range(start, last_line + 1) if lines[i - 1].endswith(target)), None)
        else:
            line = next((i for i in range(start, last_line + 1) if marker in lines[i - 1]), None)
        if not line:
            raise ValueError(f"Missing source marker for {key}: {marker}")
        starts.append((line if starts else start, text))
        start = line + 1
    return starts


def explain(functions, nodes, edges, files):
    """Attach four-part guides and resolve authored step anchors against the current file."""
    calls = {}
    for origin, target, kind, line in edges:
        if kind == "Truyền hàm" and target.startswith(origin + ".") and target in PURPOSES:
            calls.setdefault(origin, {})[line] = PURPOSES[target]
        if kind == "Gọi" and target in PURPOSES:
            if target == "platform_app.api.db.uow.run_in_transaction":
                calls.setdefault(origin, {})[line] = "Chỉ lưu các thay đổi khi toàn bộ giao dịch thành công."
            else:
                calls.setdefault(origin, {}).setdefault(line, PURPOSES[target])
    # Prepare inner transaction steps before the enclosing function needs them.
    for key in sorted(functions, key=lambda name: name.count("."), reverse=True):
        fn = functions[key]
        item = nodes[key]
        item["purpose"] = PURPOSES.get(key) or item["doc"].split("\n")[0] or item["name"]
        item["inputs"] = inputs(key, fn)
        outer = key.rpartition(".")[0]
        if outer in functions:
            used = {node.id for node in body_nodes(fn) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)}
            own = {arg.arg for arg in fn.args.args + fn.args.kwonlyargs + fn.args.posonlyargs}
            for arg in functions[outer].args.args + functions[outer].args.kwonlyargs:
                if arg.arg in used and arg.arg not in own and arg.arg not in ("self", "cls"):
                    item["inputs"].append([arg.arg, "lấy từ " + functions[outer].name + "()"])
        lines = files[item["path"]].splitlines()
        guide = GUIDES.get(key)
        if guide:
            first = fn.body[1] if ast.get_docstring(fn) is not None and len(fn.body) > 1 else fn.body[0]
            starts = guide_steps(first.lineno, fn.end_lineno, lines, guide, key)
            item["authored"] = True
            item["output"] = guide.get("output") or output(key, fn, list(body_nodes(fn)))
        else:
            body = list(body_nodes(fn))
            starts = automatic_steps(fn, body, calls.get(key, {}), item["purpose"])
            item["output"] = output(key, fn, body)
        for nested in fn.body:
            if not isinstance(nested, ast.FunctionDef) or nested.name not in ("work", "_work"):
                continue
            child = nodes[key + "." + nested.name]
            starts = [(line, text) for line, text in starts if not nested.lineno <= line <= nested.end_lineno]
            for index, (line, _, text) in enumerate(child["steps"]):
                starts.append((line if index else nested.lineno, text))
            starts.sort()
        item["steps"] = step_ranges(fn.end_lineno, lines, starts, item["path"])
