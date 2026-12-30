import streamlit as st

from platform_app.access_admin.schemas import WorkloadAssignment
from platform_app.ui.access_client import SESSION, AccessUIError, clear_session


def submit(payload, state):
    """Send a credential change with the revision displayed in the console."""
    try:
        change = WorkloadAssignment(**payload, revision=state["revision"])
        result = st.session_state[SESSION].request(
            "POST", "polaris/workload-credentials", change.model_dump(mode="json")
        )
        st.session_state["access_flash"] = (
            f"Đã {'gỡ' if change.action == 'remove' else 'cấp'} file credential cho {change.workload} · {result['operation_id']}. "
            "File đã được xác minh; workload cần đọc lại credential để áp dụng."
        )
    except ValueError:
        st.error("Chọn principal hợp lệ hoặc nhập chính xác workload để xác nhận gỡ credential.")
        return
    except AccessUIError as error:
        st.session_state["access_error"] = str(error)
        if error.status in {401, 403}:
            clear_session()
    st.session_state.pop("access_workload_state", None)
    st.rerun()


def render(polaris_state):
    """Display the current credential bindings and forms for a selected workload."""
    st.write("**Cấp credential Polaris cho workload**")
    st.caption("Chọn principal đã tạo, cấp file vào volume consumer. Không cần sao chép secret hoặc sửa file bằng tay.")
    try:
        if st.button("Tải lại trạng thái workload"):
            st.session_state.pop("access_workload_state", None)
        if "access_workload_state" not in st.session_state:
            st.session_state["access_workload_state"] = st.session_state[SESSION].request(
                "GET", "polaris/workload-credentials"
            )
        state = st.session_state["access_workload_state"]
    except AccessUIError as error:
        st.error(str(error))
        return
    workloads = state["workloads"]
    workload_rows = []
    workloads_by_id = {}
    for workload in workloads:
        workloads_by_id.setdefault(workload["id"], workload)
        principal = workload.get("principal")
        if not principal:
            principal = "Ngoài Console / chưa xác định" if workload.get("file_present") else "—"
        workload_rows.append({
            "Workload": workload["label"],
            "Volume": workload["volume"],
            "Credential": "Đã có" if workload["configured"] else "Chưa có hoặc chưa hợp lệ",
            "Principal": principal,
            "Quyền file": "Đúng" if workload["permission_ok"] else "Chưa được xác minh",
        })
    st.dataframe(workload_rows, hide_index=True, width="stretch")

    def workload_label(workload_id):
        """Show a readable label while keeping the workload ID as the form value."""
        return workloads_by_id[workload_id]["label"]

    selected = st.selectbox(
        "Workload nhận credential",
        [row["id"] for row in workloads],
        format_func=workload_label,
        key="export_workload",
    )
    row = workloads_by_id[selected]
    st.info(row["reload_hint"] + ". Thao tác này cập nhật file; không tự restart dịch vụ hoặc submit lại job.")
    st.caption(
        "Workload không giữ key MinIO: Polaris cấp credential tạm, giới hạn theo từng bảng và theo quyền của principal."
    )
    st.caption(
        "Gán role và quyền ở tab Gán / Gỡ quyền trước khi chạy workload. Credential hợp lệ chưa chứng minh principal có đủ quyền đọc/ghi dữ liệu."
    )
    principals = [principal["name"] for principal in polaris_state["principals"]]
    if not principals:
        st.warning("Tạo principal trong tab Tạo mới trước khi cấp credential.")
    with st.form("assign-workload-credential"):
        principal = st.selectbox("Principal cấp cho workload", principals, key="export_principal")
        replace = st.checkbox(
            "Cho phép thay thế nếu workload đang dùng credential khác",
            key="export_replace_" + selected + "_" + state["revision"][:12],
        )
        st.caption("Backend xác minh credential còn hợp lệ với Polaris và đặt đúng ownership/quyền file cho consumer.")
        if st.form_submit_button("Cấp credential cho workload", type="primary", disabled=not principals):
            submit({"workload": selected, "principal": principal, "confirm_replace": replace}, state)
    with st.expander("Gỡ credential khỏi workload"):
        st.warning(
            "Gỡ file không thu hồi principal hoặc token đang chạy. Consumer cần nạp lại cấu hình; dữ liệu Lakehouse không bị xóa."
        )
        with st.form("remove-workload-credential"):
            confirmation = st.text_input(
                "Nhập chính xác " + selected + " để gỡ", key="remove_export_" + selected + "_" + state["revision"][:12]
            )
            if st.form_submit_button("Gỡ credential khỏi workload"):
                submit({"action": "remove", "workload": selected, "confirm_remove": confirmation}, state)
