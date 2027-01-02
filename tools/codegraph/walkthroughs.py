import ast
import json
from collections import defaultdict

from explain import CONTENT, guide_steps, step_ranges

LESSONS = json.loads((CONTENT / "files.json").read_text(encoding="utf-8"))
SUBJECTS = json.loads((CONTENT / "subjects.json").read_text(encoding="utf-8"))


def apply_guide(item, lines, purpose, inputs, output, starts):
    item.update(purpose=purpose, inputs=inputs, output=output, steps=step_ranges(item["end"], lines, starts, item["path"]))


def table_guide(item, lines, nodes, atlas):
    name, kind = item["name"], item["kind"]
    subject, detail = SUBJECTS["tables"][name]
    if kind == "PostgreSQL":
        block = lines[item["start"] - 1 : item["end"]]
        definition = atlas["catalog"]["postgres." + name]
        pk = definition["pk"]
        constraint = next(i for i, line in enumerate(block, item["start"]) if "PRIMARY KEY (" in line)
        checks = sum("CHECK (" in line for line in block)
        inputs = [[pk, "Khóa chính của bảng"]]
        inputs.extend([col, f"Khóa ngoại tới {parent}.{key}"] for col, (parent, key) in definition["fk"].items())
        rule = f"Khóa chính {pk} định danh từng dòng."
        if "public_id" in definition["columns"]:
            rule += f" API có thể tra public_id (UUID) để lấy {pk} (BIGINT) dùng khi nối bảng."
        if checks:
            rule += f" {checks} điều kiện CHECK giới hạn dữ liệu hợp lệ ngay khi ghi."
        apply_guide(
            item,
            lines,
            f"Lưu {subject} trong PostgreSQL.",
            inputs,
            f"Bảng public.{name}. Các khóa ngoại và chỉ mục bổ sung nằm ở phần sau của schema.sql.",
            [(item["start"], detail), (constraint, rule)],
        )
        return

    spec = nodes["bronze." + name]["spec"]
    pk, cursor = spec["pk"], spec["cursor"]
    if kind == "Silver":
        steps = {
            "config(": "Dựng lại toàn bảng tham chiếu vì model đặt materialized=table."
            if spec["full"]
            else f"Dùng {pk} làm khóa MERGE, kế thừa materialized=incremental của thư mục silver.",
            "SELECT": detail + " Ép kiểu các cột để Gold nhận cùng một cấu trúc sau mỗi lần nạp.",
            "coalesce(CAST(_is_deleted": "Cờ xóa NULL được hiểu là chưa xóa. Giữ thời điểm xóa và thời điểm nạp để các model sau nhận ra thay đổi.",
            "FROM {{ source": f"Đọc bảng {name} từ nguồn bronze khai báo trong sources.yml.",
        }
        if any("from_hex(" in line for line in lines):
            steps["SELECT"] += " UUID được bỏ dấu gạch và giải mã hex sang dạng nhị phân."
        if not spec["full"]:
            steps["if is_incremental()"] = (
                "Khi cập nhật, chỉ nhận _ingested_at lớn hơn mốc lớn nhất ở Silver, mặc định đầu năm 1970 UTC. "
                f"Đây là thời điểm nạp, khác với {cursor} dùng lúc trích từ PostgreSQL."
            )
        apply_guide(
            item,
            lines,
            f"Chuẩn hóa {subject} từ Bronze sang Silver.",
            [["bronze." + name, f"Dữ liệu theo khóa {pk} và dấu vết lần nạp"]],
            f"silver.{name} giữ cả dòng đã xóa mềm. matches_bronze đối chiếu khóa {pk} giữa hai tầng.",
            guide_steps(1, item["end"], lines, {"steps": steps}, item["path"]),
        )
        return

    staging = kind == "Staging"
    source = ("postgres." if staging else "staging.") + name
    inputs = [
        [source, subject],
        [pk, "Khóa đối chiếu từng dòng"],
        [cursor, "Cột thời gian nguồn khai báo trong TableSpec"],
    ]
    if staging:
        load = "Nạp lại danh mục theo mốc chốt." if spec["full"] else f"Ở kỳ tăng dần, lọc theo {cursor}."
        output = f"staging.{name} chứa bản trích của lần ghi kèm _ingested_at, làm đầu vào cho Bronze."
    else:
        load = (
            "Nhánh full_daily thay toàn bảng."
            if spec["full"]
            else (f"Nhánh tăng dần ghép theo {pk}, so {cursor} để không ghi đè bằng phiên bản cũ hơn.")
        )
        output = f"bronze.{name} giữ trạng thái để Silver đọc, gồm cả các cột theo dõi xóa mềm."
    projection = f"Chọn {len(spec['columns'])} cột nghiệp vụ."
    if spec["excluded"]:
        projection += " Loại khỏi bản trích các cột " + ", ".join(spec["excluded"]) + "."
    start = item["start"]
    steps = [(start, f"Tra đặc tả của {subject} theo khóa {pk}. {load}")]
    if start == spec["columns_line"]:
        steps[0] = (start, steps[0][1] + " " + projection)
    else:
        steps.append((spec["columns_line"], projection))
    apply_guide(item, lines, f"Xác định cách nạp {subject} vào {kind} từ TableSpec.", inputs, output, steps)


def dbt_group(key, item, lines, links, nodes):
    gold = item["name"] == "Gold"
    inputs = [
        [nodes[target]["name"], "Seed CSV" if target.endswith(".csv") else "Model " + item["name"]]
        for target, kind in links
        if kind == "Chọn"
    ]
    if gold:
        if key.endswith("_full_daily.gold"):
            text = "reference=True chỉ dựng seed và chiều tham chiếu. Không chạy đối soát liên model hay công bố ở nhánh này."
        else:
            text = "Dựng lại toàn bộ Gold." if key.endswith("_init.gold") else "Chỉ dựng phần ngoài nhóm tham chiếu."
            text += " Đợi các model hoàn thành rồi chạy các test liên bảng. Chỉ publish nếu đạt."
            if key.endswith("_incremental_daily.gold"):
                text += " Task publish phát Asset cho sync."
        steps = [(item["start"], text)]
    else:
        text = (
            "Dùng --full-refresh để thay dữ liệu cũ."
            if key.endswith("_init.silver")
            else "Áp dụng cấu hình của từng model."
        )
        steps = [
            (item["start"], "Mỗi bảng được chọn tạo ra một task dbt riêng trong TaskGroup Silver."),
            (
                next(i for i in range(item["start"], item["end"] + 1) if "bash_command=" in lines[i - 1]),
                "dbt build chạy model và các test đi kèm. "
                + text
                + " Dùng DBT_POOL và thư mục tách riêng cho từng task.",
            ),
        ]
    apply_guide(
        item,
        lines,
        f"Điều phối {len(inputs)} đầu vào {item['name']} trong {key.split('.')[1]}.",
        inputs,
        "Các quan hệ đã chọn trong schema " + item["name"].lower() + " khi các task thành công.",
        steps,
    )


def field_description(stmt, terms):
    name = ast.unparse(stmt.target)
    parts = [terms.get(name), ast.unparse(stmt.annotation)]
    value = stmt.value
    required = value is None
    if isinstance(value, ast.Call) and ast.unparse(value.func) == "Field":
        required = not any(kw.arg in ("default", "default_factory") for kw in value.keywords)
        labels = {
            "min_length": "độ dài tối thiểu",
            "max_length": "độ dài tối đa",
            "ge": "≥",
            "gt": ">",
            "le": "≤",
            "lt": "<",
            "default": "mặc định",
            "default_factory": "tạo mặc định bằng",
            "pattern": "mẫu",
            "validation_alias": "đọc từ",
        }
        for kw in value.keywords:
            parts.append(f"{labels.get(kw.arg, kw.arg)} {ast.unparse(kw.value)}")
    elif isinstance(value, ast.Constant):
        parts.append("mặc định " + ast.unparse(value))
    return name, " · ".join(part for part in parts if part), required


def class_guide(key, item, tree, lines, nodes, links, terms):
    name = item["name"]
    table = next((nodes[k]["name"] for k, kind in links if kind == "Ánh xạ ORM"), None)
    bases = [ast.unparse(base) for base in tree.bases]
    inputs = []
    if table:
        subject, detail = SUBJECTS["tables"][table]
        purpose = f"Ánh xạ {subject} giữa SQLAlchemy và bảng {table}."
        first = detail
        output = (
            f"Một đối tượng {name} biểu diễn một dòng của {table}. Việc lưu thay đổi do phiên giao dịch quyết định."
        )
        inputs.append(("public." + table, "Bảng nguồn trong database/schema.sql"))
    else:
        if name not in SUBJECTS["classes"]:
            return
        purpose = SUBJECTS["classes"][name]
        output = f"Kiểu {name} dùng trong {key.rsplit('.', 1)[0]}."
        if set(bases) & {"Strict", "BaseModel", "BaseSettings"}:
            first = "Pydantic đọc các trường theo kiểu khai báo và kiểm tra ràng buộc trước khi tạo đối tượng."
            output = f"Đối tượng {name} hợp lệ hoặc lỗi xác thực chỉ ra trường cần sửa."
        elif set(bases) & {"Exception", "RuntimeError"}:
            first = "Tách loại lỗi để nơi gọi có thể bắt và xử lý riêng khi gặp tình huống này."
            output = f"Ngoại lệ {name}, được truyền tới khối xử lý lỗi khi có lệnh raise."
        elif any(ast.unparse(d).startswith("dataclass") for d in tree.decorator_list):
            first = "dataclass tạo các phương thức chuẩn từ trường khai báo, giúp các hàm trao đổi dữ liệu theo tên."
        else:
            first = f"Khai báo {name}" + (" kế thừa " + ", ".join(bases) if bases else "") + "."
    steps = [(item["start"], first)]
    fields = [stmt for stmt in tree.body if isinstance(stmt, ast.AnnAssign)]
    if fields:
        required = []
        for stmt in fields:
            field, meaning, mandatory = field_description(stmt, terms)
            inputs.append((field, meaning))
            if mandatory:
                required.append(field)
        if not table:
            text = f"Khai báo {len(fields)} trường. Xem kiểu dữ liệu và giá trị mặc định ở mục Đầu vào."
            if required and set(bases) & {"Strict", "BaseModel"}:
                text = "Các trường bắt buộc gồm " + ", ".join(required) + "."
            steps.append((fields[0].lineno, text))
        else:
            steps.append(
                (fields[0].lineno, "mapped_column mô tả kiểu lưu, tính bắt buộc và các khóa cho từng thuộc tính.")
            )
    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            method = nodes[key + "." + stmt.name]
            if not fields and stmt.name == "__init__":
                inputs.extend(method["inputs"])
            steps.append((method["start"], stmt.name + " · " + method["purpose"]))
        elif isinstance(stmt, ast.Assign) and ast.unparse(stmt.targets[0]) == "__table_args__":
            steps.append(
                (stmt.lineno, "Khai báo ràng buộc và chỉ mục ở mức bảng để kiểm tra dữ liệu hoặc hỗ trợ truy vấn.")
            )
    apply_guide(item, lines, purpose, inputs, output, sorted(steps))


def module_guide(key, item, tree, lines, nodes):
    if key not in SUBJECTS["modules"]:
        if item["name"] != "__init__.py" or len(tree.body) > int(ast.get_docstring(tree) is not None):
            return
        purpose = f"Đánh dấu thư mục {key} là một gói Python."
        steps = [(1, "Phần mô tả đặt ngữ cảnh cho gói khi import.")] if tree.body else []
        apply_guide(item, lines, purpose, [], f"Gói {key} không có thao tác xử lý nghiệp vụ khi được nạp.", steps)
        return
    purpose, source, output = SUBJECTS["modules"][key]
    steps = []
    for stmt in tree.body:
        if isinstance(stmt, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            child = nodes[key + "." + stmt.name]
            if child.get("purpose"):
                steps.append((child["start"], stmt.name + " · " + child["purpose"]))
        elif isinstance(stmt, (ast.Assign, ast.AnnAssign)):
            target = stmt.targets[0] if isinstance(stmt, ast.Assign) else stmt.target
            name = ast.unparse(target)
            section = SUBJECTS["sections"].get(key + "." + name)
            if section:
                steps.append((stmt.lineno, name + " · " + section))
        elif isinstance(stmt, ast.If) and "__name__" in ast.unparse(stmt.test):
            steps.append((stmt.lineno, "Chạy điểm vào khi gọi trực tiếp tệp này, bỏ qua khi chỉ import module."))
    if not steps or steps[0][0] > 1:
        imports = [stmt.module for stmt in tree.body if isinstance(stmt, ast.ImportFrom) and stmt.module in nodes]
        intro = "Dùng các thành phần nội bộ từ " + ", ".join(dict.fromkeys(imports)) + "." if imports else source
        steps.insert(0, (1, intro))
    apply_guide(item, lines, purpose, [["Thành phần sử dụng", source]], output, steps)


def explain_sources(nodes, files, edges, definitions, atlas):
    lines = {name: text.splitlines() or [""] for name, text in files.items()}
    links = defaultdict(list)
    for origin, target, kind, _ in edges:
        links[origin].append((target, kind))
    for key, item in nodes.items():
        source = lines[item["path"]]
        kind = item["kind"]
        if key in LESSONS:
            lesson = LESSONS[key]
            inputs = list(lesson.get("inputs", []))
            for target, relation in dict.fromkeys(links[key]):
                if relation in ("live", "ref"):
                    inputs.append(
                        [nodes[target]["name"], "Chỉ dòng chưa xóa" if relation == "live" else "Quan hệ qua ref"]
                    )
            starts = guide_steps(item["start"], item["end"], source, lesson, key)
            if kind == "Gold" and key.endswith(".sql"):
                item["rationale"] = lesson["rationale"]
                item["questions"] = lesson["questions"]
            if kind == "Notebook":
                item["math"] = {line: note["math"] for line, note in starts}
                item["sections"] = lesson["sections"]
                starts = [(line, note["text"]) for line, note in starts]
            apply_guide(item, source, lesson["purpose"], inputs, lesson["output"], starts)
            item["authored"] = True
        elif kind in ("PostgreSQL", "Staging", "Bronze", "Silver"):
            table_guide(item, source, nodes, atlas)
        elif kind == "dbt":
            dbt_group(key, item, source, links[key], nodes)
        elif kind == "Lớp":
            class_guide(key, item, definitions[key], source, nodes, links[key], atlas["terms"])
    for key, item in nodes.items():
        if item["kind"] == "Module" and key not in LESSONS:
            module_guide(key, item, definitions[key], lines[item["path"]], nodes)
