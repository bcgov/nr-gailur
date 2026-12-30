# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_gailur_validate_case
# Check whether a case and its TANTALIS prefill are ready for evidence preparation or report review.
# - **Without a case:** Start a fresh interactive session without operational services. Leave both parameters blank and run sections 1–6 once.
# - **Repeat as needed:** Run 7 for readiness or 7A for settings and test ID eligibility. Switch between them in the same session.
# - **Run all:** In this session, it checks readiness and opens the panel without reading settings or starting a case.
# - **With a case:** Follow section 8 in a separate, authorized session. The result is a validation status, not a report.


# MARKDOWN ********************

# ## 1. Case identifier and optional job check
# - **Defaults:** Both parameters are strings saved as `""`. Supply at most one at runtime. Do not edit the saved values.
# - **Pipeline:** Supply `CaseID` as ASCII digits, including any leading zeros. Leave `SmokeMode` blank. A missing ID stops the pipeline.
# - **Unattended check:** Set `SmokeMode` to `Readiness` or `Settings` with blank `CaseID`. Use an approved direct job without a pipeline or operational services.
# - **Interactive session:** Leave both blank. Do not invoke this notebook as a reference or nested run.

# PARAMETERS CELL ********************

# nb_gailur_validate_case | Business input for pipelines; diagnostic selector for jobs only.
CaseID = ""
SmokeMode = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load the shared checks
# - Load `nb_gailur_shared` once in this session before creating records. The reference produces no output.
# - If the reference fails, stop. Do not use cached definitions or local imports.

# CELL ********************

%run nb_gailur_shared

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Load the checks and understand eligibility
# - **Source:** `vl_gailur_runtime_settings.AllowedCaseIDs` must contain unique text IDs separated by semicolons.
# - **Matching:** Ignore spaces around list entries, never around the requested ID. Empty, duplicate or invalid entries invalidate the whole list.
# - **Access:** Eligibility does not grant permission to view or process a case.

# CELL ********************

import json
from multiprocessing.pool import ThreadPool
from dataclasses import dataclass
from typing import Callable, Literal


# Stop the calling stage without returning case details or raw service errors.
class CaseBlocked(Exception):
    """Only fixed, non-identifying messages may cross the notebook boundary."""


# Distinguish an authorized inspection problem from a denial without logging document details.
class PrefillBlocked(CaseBlocked):
    """Generic prefill validation failed after access was checked."""


class CaseCancelled(CaseBlocked):
    """The operator cancelled input or interrupted a confirmed registration."""


class ReadFailed(CaseBlocked):
    """The bounded read failed or timed out without a usable result."""


READ_TIMEOUT_SECONDS = 10


if globals().get("RUNTIME_LIBRARY") != "vl_gailur_runtime_settings" or globals().get("CONTRACT_VERSION") != "1" or not all(callable(globals().get(name)) for name in (
    "Capture", "Occurrence", "AccessScope", "ProcessingApproval",
    "require_authorized", "eligible", "shared_readiness", "_approval_reference",
    "allowed_cases", "search_refinement_limit", "folder_status", "RegistrationAttempt", "RegistrationReceipt", "RegistrationInventory",
    "eligible_manifest", "manifest_index", "require_scoped_inventory", "trusted_registration_request", "confirm_validation_outcome",
)):
    raise CaseBlocked("The shared validation reference is missing or incompatible.")

DENIED = "Case validation could not establish an authorized scope."
TECHNICAL = "A technical error prevented case lookup."
MISSING = "No TANTALIS-prefilled Word template was found for this case."

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Verify the case records in Bronze
# - **Trusted inputs:** The host supplies the authenticated user, purpose, approved capture, cutoff and current grants. These are not notebook parameters.
# - **Lookup:** Return metadata for the approved case only. This notebook does not open or hash files.
# - **Registration:** Both routes require a `RegistrationAttempt`, a `RegistrationReceipt` and a `RegistrationInventory` in `BronzeReceipt.inventory`.
# - **Inventory:** Compare the source with independent Bronze records for the same attempt and approval. Verify checksums, folders and parent links.
# - **Completeness:** Require at least one retained original and exactly one reader record per filing.
# - **Exclusions:** Remove only individually approved occurrences from both eligible lists. Retained exclusions must still match. Never exclude a template.
# - **Templates:** Set `BronzeReceipt.template_inventory_complete` to `True` only after verifying the entire template inventory, even if empty. Otherwise validation stops.
# ### Preparing evidence or reviewing a report
# - **Required:** Supply nonempty `access_scope` and `execution_id` strings, plus `processing_approval` and an independent `verified_approval` (both `ProcessingApproval`).
# - **Match:** Check the capture, cutoff, application, review date, purpose, user, inventory, disclosure, processing grant and tracked attempt.
# - **Stop** before lookup if approval is missing, expired or inconsistent.
# - **Policy review:** No shortlist is required. Policy discovery and applicability checks happen separately after approval. A policy does not prove a case action.


# CELL ********************

# Keep the inspection result alongside the approved filing for version and identity checks.
@dataclass(frozen=True, kw_only=True)
class Prefill:
    occurrence: Occurrence
    readable_docx: bool
    tantalis_case_id: str
    observed_version: str
    observed_hash: str


# Distinguish a verified empty folder from an incomplete template inventory.
@dataclass(frozen=True, kw_only=True)
class BronzeReceipt:
    capture: Capture
    case_folder: str
    template_inventory_complete: bool
    templates: tuple[Prefill, ...]
    inventory: RegistrationInventory | None = None


# Keep case processing authority separate from later policy discovery and citation decisions.
@dataclass(frozen=True, kw_only=True)
class Request:
    purpose: Literal["register", "prepare", "report"]
    principal_id: str
    capture: Capture
    grants: tuple[AccessScope, ...]
    lookup: Callable[[Capture], tuple[BronzeReceipt, ...]]
    registration_attempt: RegistrationAttempt | None = None
    expected_receipt: RegistrationReceipt | None = None
    access_scope: str | None = None
    execution_id: str | None = None
    processing_approval: ProcessingApproval | None = None
    verified_approval: ProcessingApproval | None = None
    manual_workspace_id: str | None = None
    manual_activity_id: str | None = None
    manual_execution_id: str | None = None
    manual_approval_reference: str | None = None
    manual_audit_ready: bool = False


# Separate technical lookup failures from access denial; neither means the template is absent.
def lookup_receipts(request: Request) -> tuple[BronzeReceipt, ...]:
    """Fetch the requested capture's metadata without exposing provider errors."""
    try:
        return request.lookup(request.capture)
    except PermissionError:
        failure = CaseBlocked(DENIED)
    except (RuntimeError, OSError):
        failure = CaseBlocked(TECHNICAL)
    # Raise outside the handler so the adapter exception is not retained as context.
    raise failure from None


# Check authority before lookup, then require one matching receipt and a complete inventory.
def resolve_receipt(case_id: str, request: Request) -> BronzeReceipt:
    """Check current operation authority before lookup and again before accepting the receipt."""
    capture = request.capture
    if (type(capture) is not Capture or capture.case_id != case_id
            or request.purpose not in ("register", "prepare", "report")
            or type(request.grants) is not tuple or not callable(request.lookup)):
        raise CaseBlocked(DENIED)
    action = "register" if request.purpose == "register" else "process"
    scope = AccessScope(contract_version=capture.contract_version, principal_id=request.principal_id,
                        action=action, capture=capture)
    require_authorized(scope, request.grants)
    if action == "process":
        approval = request.processing_approval
        if (type(approval) is not ProcessingApproval or type(request.verified_approval) is not ProcessingApproval
                or approval != request.verified_approval):
            raise CaseBlocked(DENIED)
        approval.require_current(capture, request.principal_id, request.purpose, request.access_scope, request.execution_id)
    else:
        attempt, source = request.registration_attempt, request.expected_receipt
        if (type(attempt) is not RegistrationAttempt or attempt.principal_id != request.principal_id
                or type(source) is not RegistrationReceipt or source.capture != capture or source.grants != request.grants):
            raise CaseBlocked(DENIED)
        expected = eligible_manifest(source, attempt)

    matches = lookup_receipts(request)
    if action == "process":
        approval.require_current(capture, request.principal_id, request.purpose, request.access_scope, request.execution_id)
    if type(matches) is not tuple or len(matches) != 1:
        raise CaseBlocked(DENIED)
    receipt = matches[0]
    if (type(receipt) is not BronzeReceipt or receipt.capture != capture
            or receipt.case_folder != f"Files/Cases/{case_id}/"
            or getattr(receipt, "template_inventory_complete", None) is not True
            or type(receipt.templates) is not tuple):
        raise CaseBlocked(DENIED)
    if action == "register":
        attempt.require_active()
        observed = receipt.inventory
        require_scoped_inventory(capture, observed, execution_id=attempt.execution_id,
                                 authorization_reference=attempt.approval_reference)
        templates = {f.occurrence_id: f for f in source.expected_files if f.source_role == "template"}
        if (manifest_index(capture, observed.files, observed.observed_metadata) != expected
                or observed.inspected_prefills != receipt.templates or len(receipt.templates) != len(templates)
                or any(type(item) is not Prefill or type(item.occurrence) is not Occurrence for item in receipt.templates)
                or {item.occurrence.occurrence_id: item.occurrence for item in receipt.templates} != templates):
            raise CaseBlocked(DENIED)
    return receipt

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Validate the prefill for the requested stage
# - **Matched:** Compare the inspected prefill with the approved template, case, version and hash. Reporting requires a match.
# - **Absent:** Only a verified empty template inventory allows registration or preparation without a prefill.
# - **Stop** if the prefill is invalid. Never substitute a blank template. The two writable Word fields are checked separately.

# CELL ********************

# Permit absence only outside reporting. For a supplied prefill, check access, case, version and hash.
def prefill_status(request: Request, receipt: BronzeReceipt) -> str:
    """Return Matched or an allowed Absent; never substitute a blank or different prefill."""
    if not receipt.templates:
        if request.purpose == "report":
            raise CaseBlocked(MISSING)
        return "Absent"

    for item in receipt.templates:
        if type(item) is not Prefill or type(item.occurrence) is not Occurrence:
            raise CaseBlocked(DENIED)
        filing = item.occurrence
        if filing.capture != request.capture or filing.source_role != "template":
            raise CaseBlocked(DENIED)
        require_authorized(AccessScope(
            contract_version=request.capture.contract_version, principal_id=request.principal_id,
            action="open", capture=request.capture, occurrence=filing,
        ), request.grants)
    if len(receipt.templates) != 1:
        raise PrefillBlocked("More than one prefilled Word template was found.")
    item = receipt.templates[0]
    if item.readable_docx is not True or type(item.tantalis_case_id) is not str or not item.tantalis_case_id:
        raise PrefillBlocked("The TANTALIS prefill is invalid or unreadable.")
    if item.tantalis_case_id != request.capture.case_id:
        raise PrefillBlocked("The prefill belongs to a different case.")
    if (item.observed_version != item.occurrence.document_version_id
            or item.observed_hash != item.occurrence.content_hash):
        raise PrefillBlocked("The prefill does not match the approved document version.")
    return "Matched"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Interpret the validation result
# - **Success:** `validate_case` returns `RegistrationValidated`, `ReadyForPreparation` or `ReadyForReportChecks` for the approved purpose.
# - **Limits:** Registration does not authorize preparation. No result starts another step, extracts content or writes files.
# - **Failure:** Missing, ambiguous or inaccessible captures produce the same denial. Timeouts are technical errors. Do not log inputs or raw errors.

# CELL ********************

# Return only the scoped references and stage result after all applicable checks pass.
def validate_case(case_id: str, *, allowed_case_ids: str, request: Request) -> dict[str, str]:
    """Return the five restricted string fields for one eligible case or raise CaseBlocked."""
    if not eligible(case_id, allowed_case_ids) or type(request) is not Request:
        raise CaseBlocked(DENIED)
    failure = None
    try:
        receipt = resolve_receipt(case_id, request)
        template = prefill_status(request, receipt)
    except (ValueError, TypeError, LookupError, OSError):
        failure = CaseBlocked(DENIED)
    if failure is not None:
        raise failure from None
    status = {"register": "RegistrationValidated", "prepare": "ReadyForPreparation",
              "report": "ReadyForReportChecks"}[request.purpose]
    return {
        "Status": status,
        "CaseID": receipt.capture.case_id,
        "EvidenceCaptureID": receipt.capture.evidence_capture_id,
        "CutoffAt": receipt.capture.cutoff_at.isoformat(),
        "PrefillStatus": template,
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Choose how to run the checks
# - **Without a case:** Repeat 7 and 7A in any order. Neither starts tracking or continues to section 8. Use a new session for operations.
# - **With a case:** The host must provide trusted services. For registration, verify the user, workspace, activity, case scope, grant and approved attempt.
# - **Tracking:** The interactive host confirms the outcome in `ExecutionRuns`. The pipeline manages its own tracking. This notebook issues no SQL.
# - **Outside Fabric:** Without `notebookutils`, blank parameters run local input checks only. This does not verify a case or Fabric connectivity.

# CELL ********************

# Exercise the input rules offline without resolving a capture or contacting a service.
def check_inputs():
    """Raise AssertionError if synthetic IDs no longer obey the exact text contract."""
    if not eligible("01", " 01 ; 2 ") or eligible("1", "01;2"):
        raise AssertionError("Exact text comparison failed.")
    for value in (1, "", " 01", "01;2", "*", "\u0661"):
        if eligible(value, "01;2"):
            raise AssertionError("Invalid operator input accepted.")
    for setting in (None, "", "01;", ";01", "01;;2", "01; 01", "01;*"):
        if eligible("01", setting):
            raise AssertionError("Invalid allowlist accepted.")


# Inspect loaded definitions only, without retrieving settings, prompting or opening a case.
def case_readiness() -> str:
    """Describe loaded bindings without authenticating the user or reading case metadata."""
    services = "missing" if globals().get("registration_services") is None else "present, unverified"
    adapter = "present, unverified" if callable(globals().get("trusted_case_request")) else "missing"
    return shared_readiness() + " Registration services: " + services + ". Pipeline adapter: " + adapter + "."


# Identify a direct Fabric run. Runtime flags route the call but never authorize a case.
def execution_mode(context) -> str:
    """Distinguish a direct pipeline, interactive session or unattended context."""
    workspace = context["currentWorkspaceId"]
    if (context["isReferenceRun"] is not False or context.get("parentRunId") or context.get("rootRunId")
            or type(workspace) is not str or not workspace or workspace.strip() != workspace or workspace == "*"):
        raise CaseBlocked(DENIED)
    if context["isForPipeline"] is True and context["isForInteractive"] is False:
        return "pipeline"
    if context["isForPipeline"] is False and context["isForInteractive"] is False:
        return "unattended"
    if context["isForPipeline"] is not False or context["isForInteractive"] is not True:
        raise CaseBlocked(DENIED)
    for field in ("userId", "activityId", "currentWorkspaceId"):
        value = context[field]
        if type(value) is not str or not value or value.strip() != value or value == "*":
            raise CaseBlocked(DENIED)
    return "interactive"


# Bound the driver wait, not the underlying SDK call. Never retrieve a worker exception.
def bounded_read(read, *args):
    """Return one read result or a fixed failure. A timeout requires session disposal."""
    # A host cancellation must not escape a worker thread or print its traceback.
    def invoke():
        """Keep an interrupted private read distinct from a transport failure."""
        try:
            return False, read(*args)
        except (EOFError, KeyboardInterrupt):
            return True, None

    with ThreadPool(1) as pool:
        pending = pool.apply_async(invoke)
        try:
            pending.wait(READ_TIMEOUT_SECONDS)
        except KeyboardInterrupt:
            cancelled, value = True, None
        else:
            if not pending.ready():
                raise ReadFailed("Read timed out. Stop and discard the session.")
            if not pending.successful():
                raise ReadFailed("Read failed or returned invalid settings. Stop and discard the session.")
            cancelled, value = pending.get()
    if cancelled:
        raise CaseCancelled("Read cancelled. Stop and discard the session.")
    return value


# Require the adapter's independent manual approval and audited attempt for this identity and activity.
def require_manual_scope(request: Request, context) -> None:
    """Reject requests that do not bind registration to this user, workspace and activity."""
    if (type(request) is not Request or request.purpose != "register"
            or request.principal_id != context["userId"] or request.manual_activity_id != context["activityId"]
            or request.manual_workspace_id != context["currentWorkspaceId"]
            or request.manual_audit_ready is not True):
        raise CaseBlocked(DENIED)
    _approval_reference(request.manual_approval_reference)
    _approval_reference(request.manual_execution_id)


# An invalid list is a configuration failure, never a negative membership result.
def checked_case_ids(library):
    """Parse the required text list without trimming the requested ID."""
    entries = allowed_cases(library.AllowedCaseIDs)
    if not entries:
        raise ValueError("Invalid eligibility configuration.")
    return entries


# Read all four active properties once, returning nothing until the entire check passes.
def settings_summary():
    """Return aggregate diagnostics only, never IDs, URLs or destination approval."""
    library = notebookutils.variableLibrary.getLibrary(RUNTIME_LIBRARY)
    return {"AllowedCaseCount": len(checked_case_ids(library)), "MaxSearchRefinements": search_refinement_limit(library),
            "RefinementType": "Integer", "CitationBase": folder_status(library.SharePointCitationBaseUrl),
            "OutputFolder": folder_status(library.SharePointOutputFolderUrl)}


# Validate the current session again on every click, not just when the panel opens.
def diagnostic_context():
    """Return the direct run mode only if the shared checks are available."""
    try:
        mode = execution_mode(notebookutils.runtime.context)
        shared_readiness()
    except (AttributeError, LookupError, NameError, TypeError, ValueError, RuntimeError, OSError):
        mode = None
    if (mode is None or globals().get("RUNTIME_LIBRARY") != "vl_gailur_runtime_settings"
            or type(globals().get("CaseID")) is not str or type(globals().get("SmokeMode")) is not str):
        raise CaseBlocked(DENIED)
    if mode != "pipeline" and (CaseID or (mode == "interactive" and SmokeMode) or any(
            name in globals() for name in ("registration_services", "trusted_case_request", "private_case_input"))):
        raise CaseBlocked(DENIED)
    return mode


# Import display controls only for an explicitly interactive session.
def show_settings_panel():
    """Display two read-only actions. Rendering the panel never reads the library."""
    global _settings_panel
    try:
        import ipywidgets as widgets
        from IPython.display import display as show
    except ImportError:
        raise CaseBlocked("The interactive controls are unavailable. No settings read.") from None
    settings = widgets.Button(description="Check settings")
    field = widgets.Password(description="Test ID", continuous_update=False)
    eligibility = widgets.Button(description="Check eligibility")
    result = widgets.Label(value="Use only synthetic or publicly cleared test IDs.")
    panel = widgets.VBox([settings, field, eligibility, result])

    # Load only the current list. The worker never receives or retains the test ID.
    def read_allowed_cases():
        """Read eligibility independently of the refinement and folder settings."""
        return checked_case_ids(notebookutils.variableLibrary.getLibrary(RUNTIME_LIBRARY))

    # Consume input once. An obsolete panel must not start a read or change a newer session.
    def check(button):
        """Show only fixed messages or the validated aggregate settings summary."""
        global _review_route
        value = field.value if button is eligibility else ""
        field.value = ""
        if globals().get("_settings_panel") is not panel or globals().get("_review_route") != "interactive":
            result.value = "Inactive panel. No settings read."
            return
        _review_route = "blocked"
        settings.disabled = eligibility.disabled = field.disabled = True
        result.value = "Checking..."
        try:
            if diagnostic_context() != "interactive":
                raise CaseBlocked(DENIED)
            if button is settings:
                summary = bounded_read(settings_summary)
                result.value = ("Eligible IDs: {AllowedCaseCount} | Refinements: {MaxSearchRefinements} "
                                "({RefinementType}) | Citations: {CitationBase} | Output: {OutputFolder}").format(**summary)
            elif not value.isascii() or not value.isdigit():
                result.value = "Invalid ID. Enter digits only, without spaces."
            else:
                result.value = "Eligible" if value in bounded_read(read_allowed_cases) else "Not eligible"
        except (ReadFailed, CaseCancelled) as error:
            result.value = str(error)
        except (CaseBlocked, KeyboardInterrupt):
            result.value = "Check blocked. Stop and discard the session."
        else:
            _review_route = "interactive"
            settings.disabled = eligibility.disabled = field.disabled = False
        finally:
            del value

    settings.on_click(check)
    eligibility.on_click(check)
    _settings_panel = panel
    show(panel)


# Reject a missing business parameter before touching settings or a pipeline adapter.
def require_pipeline_id():
    """Allow only an exact text ID and no diagnostic selection."""
    if (type(SmokeMode) is not str or SmokeMode != "" or type(CaseID) is not str
            or not CaseID.isascii() or not CaseID.isdigit()):
        raise CaseBlocked(DENIED)


# Only interactive diagnostics can repeat. A failure must never reopen the operational path.
def review_route(section: str) -> str:
    """Route a repeatable check, a single unattended job or a direct pipeline."""
    global _review_route
    previous = globals().get("_review_route")
    _review_route = "blocked"
    if previous not in (None, "interactive", "settings_pending"):
        raise CaseBlocked("Start a fresh session before continuing.")
    if "_settings_panel" in globals():
        _settings_panel.children[1].value = ""
        if section == "Settings":
            for control in _settings_panel.children:
                control.close()
            _settings_panel.close()
    if "notebookutils" not in globals():
        if (previous is not None or section != "Readiness" or type(CaseID) is not str or CaseID
                or type(SmokeMode) is not str or SmokeMode or any(name in globals() for name in (
                    "registration_services", "trusted_case_request", "private_case_input"))):
            raise CaseBlocked(DENIED)
        check_inputs()
        print("Offline input checks passed. No case lookup performed.")
        return "reviewed"
    mode = diagnostic_context()
    if previous == "interactive" and mode != "interactive":
        raise CaseBlocked(DENIED)
    if previous == "settings_pending" and (mode != "unattended" or section != "Settings" or SmokeMode != section):
        raise CaseBlocked(DENIED)
    if mode == "interactive":
        if section == "Readiness":
            print(case_readiness())
        else:
            show_settings_panel()
        return "interactive"
    if section == "Readiness" and mode == "pipeline":
        require_pipeline_id()
        return "pipeline"
    if mode == "unattended" and section == "Readiness" and SmokeMode == "Settings":
        return "settings_pending"
    if mode != "unattended" or SmokeMode != section or (section == "Settings" and previous != "settings_pending"):
        raise CaseBlocked(DENIED)
    result = {"SmokeMode": section, "Status": "PASS"}
    if section == "Settings":
        result.update(bounded_read(settings_summary))
    notebookutils.notebook.exit(json.dumps(result))
    return "reviewed"


# Registration uses a pre-existing approved audit attempt, never a user-supplied override.
def run_registration(context, services) -> None:
    """Confirm the existing attempt, validate one private ID and acknowledge its outcome."""
    reader = globals().get("private_case_input")
    if not callable(reader):
        raise CaseBlocked("Verified private input is unavailable. Registration blocked.")
    failure = None
    try:
        if not all(callable(getattr(services, name, None)) for name in (
                "confirm_attempt", "authorized_receipts", "read_inventory", "confirm_outcome")):
            raise CaseBlocked("Registration services are not available.")
        attempt = services.confirm_attempt(context)
        if type(attempt) is not RegistrationAttempt:
            raise CaseBlocked(DENIED)
        attempt.require_current(context)
    except KeyboardInterrupt:
        failure = CaseCancelled("Start interrupted. Reconcile tracking before retry.")
    except (AttributeError, LookupError, PermissionError, TypeError, ValueError):
        failure = CaseBlocked(DENIED)
    except (OSError, RuntimeError):
        failure = CaseBlocked(TECHNICAL)
    if failure is not None:
        raise failure from None

    try:
        allowed = notebookutils.variableLibrary.getLibrary(RUNTIME_LIBRARY).AllowedCaseIDs
        if not allowed_cases(allowed):
            raise CaseBlocked(DENIED)
        case_id = bounded_read(reader, attempt, READ_TIMEOUT_SECONDS)
        attempt.require_current(context)
        if not eligible(case_id, allowed):
            raise CaseBlocked(DENIED)
        request = trusted_registration_request(services, attempt, context, case_id, request_type=Request,
                                               receipt_type=BronzeReceipt, prefill_type=Prefill)
        require_manual_scope(request, context)
        result = validate_case(case_id, allowed_case_ids=allowed, request=request)
        attempt.require_current(context)
        outcome = "VALIDATED"
    except PrefillBlocked:
        outcome, failure = "INVALID_PREFILL", CaseBlocked("The supplied prefill could not be verified.")
    except (KeyboardInterrupt, CaseCancelled):
        outcome, failure = "CANCELLED", CaseCancelled("Validation cancelled. No processing started.")
    except ReadFailed:
        outcome, failure = "TECHNICAL_FAILURE", CaseBlocked(TECHNICAL)
    except CaseBlocked as error:
        outcome = "TECHNICAL_FAILURE" if str(error) == TECHNICAL else "DENIED"
        failure = CaseBlocked(TECHNICAL if outcome == "TECHNICAL_FAILURE" else DENIED)
    except (AttributeError, LookupError, PermissionError, TypeError, ValueError):
        outcome, failure = "DENIED", CaseBlocked(DENIED)
    except (OSError, RuntimeError):
        outcome, failure = "TECHNICAL_FAILURE", CaseBlocked(TECHNICAL)
    try:
        confirm_validation_outcome(services, attempt, outcome)
    except (KeyboardInterrupt, AttributeError, LookupError, OSError, TypeError, ValueError, RuntimeError):
        failure = CaseBlocked("Execution tracking was not confirmed. Reconcile the attempt before retry.")
    if failure is not None:
        raise failure from None
    print("Validation only. Capture verified. Prefill: " + result["PrefillStatus"] + ". No processing started.")


# Only direct interactive runs use the scoped registration adapter. Preserve the pipeline contract.
def run_validation():
    """Route to a safe interactive summary or return scoped JSON to the direct pipeline."""
    failure = None
    try:
        context = notebookutils.runtime.context
        mode = execution_mode(context)
        if type(SmokeMode) is not str or SmokeMode != "" or mode == "unattended":
            raise CaseBlocked(DENIED)
        if "_review_route" in globals() and (_review_route != "pipeline" or mode != "pipeline"):
            raise CaseBlocked(DENIED)
        if mode == "interactive":
            if type(CaseID) is not str or CaseID != "" or "trusted_case_request" in globals():
                raise CaseBlocked(DENIED)
            return run_registration(context, globals().get("registration_services"))
        require_pipeline_id()
        if not callable(globals().get("trusted_case_request")):
            raise CaseBlocked("The trusted case lookup adapter is not available.")
        settings = notebookutils.variableLibrary.getLibrary(RUNTIME_LIBRARY)
        allowed = settings.AllowedCaseIDs
        case_id = CaseID
        if not eligible(case_id, allowed):
            raise CaseBlocked(DENIED)
        request = trusted_case_request(context, case_id, request_type=Request,
                                       receipt_type=BronzeReceipt, prefill_type=Prefill)
        if type(request) is Request and request.purpose == "register":
            attempt = request.registration_attempt
            if (type(attempt) is not RegistrationAttempt or attempt.workspace_id != context["currentWorkspaceId"]
                    or attempt.activity_id != context["activityId"]):
                raise CaseBlocked(DENIED)
    except (AttributeError, LookupError, PermissionError, TypeError, ValueError):
        failure = CaseBlocked(DENIED)
    except (OSError, RuntimeError):
        failure = CaseBlocked(TECHNICAL)
    if failure is not None:
        raise failure from None
    result = validate_case(case_id, allowed_case_ids=allowed, request=request)
    notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Readiness only
# - **Interactive:** Leave both parameters blank. Run 1–6 once without operational services, then repeat this cell as needed. It never reads settings.
# - **Expected:** The shared definitions loaded and the registration and pipeline services are absent.
# - **Job:** A `Readiness` job returns JSON with `SmokeMode=Readiness` and `Status=PASS` as strings. A `Settings` job proceeds to 7A instead.
# - **Next:** Stop or switch to 7A. Clear outputs. On failure, stop and discard the session.

# CELL ********************

# Repeat readiness without enabling case validation.
_review_route = review_route("Readiness")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7A. Check settings or test eligibility
# - **Interactive:** After 1–6, run this cell to open the panel. Only a button click reads the library. Repeat either check or switch back to 7.
# - **Check settings:** Read all four current settings and compare the summary with the approved configuration. No test ID is needed.
# - **Check eligibility:** Enter a synthetic or publicly cleared test ID, including leading zeros. This checks only `AllowedCaseIDs`, not case existence or access.
# - **Privacy:** The field masks input and clears on submission. Masking is not secure storage. Never enter a confidential ID or save widget state.
# - **Job:** `SmokeMode=Settings` returns the summary as JSON with `SmokeMode=Settings` and `Status=PASS`. Jobs do not open the panel or check an ID.
# - **Numbers:** `AllowedCaseCount` is a positive integer. `MaxSearchRefinements` is an integer from 0 to 2, with `RefinementType=Integer`.
# - **Folders:** `CitationBase` and `OutputFolder` show `NOT CONFIGURED` for empty strings. `CONFIGURED` confirms syntax only, not access, approval or working links.
# - **Stop** on a failed, interrupted or timed-out read. The 10-second wait does not cancel a slow read. Discard the session and check for outstanding work before retrying.

# CELL ********************

# A pipeline or completed unattended check must not open interactive controls.
if globals().get("_review_route") not in ("reviewed", "pipeline"):
    _review_route = review_route("Settings")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Validate a case with separate authorization
# - **Interactive registration:** Start fresh with blank parameters. Run 1–6 once, **skip both 7 and 7A**, then run this cell only. Never clear the guard.
# - **Private input:** The host must supply `registration_services` and a verified, session-only `private_case_input(attempt, timeout_seconds)`.
# - **Limit:** The host must return one text ID within 10 seconds. Never type or save an ID in the notebook. There is no keyboard fallback.
# - **Confirmation:** Send only the execution reference and outcome code to tracking. After acknowledgement, display a validation message and `Matched` or `Absent`.
# - **Pipeline:** Supply `CaseID`, leave `SmokeMode` blank and use `trusted_case_request`. Only the authorized caller receives the JSON from `notebookutils.notebook.exit`.
# - **Output:** `Status`, `CaseID`, `EvidenceCaptureID`, `CutoffAt` (ISO 8601 with offset) and `PrefillStatus` are strings. Do not log the result.
# - **Stop** on denied access, inconsistent records, failed lookup or missing tracking.
# - **Retry:** Reconcile the prior attempt before a new authorized, linked attempt. Changed evidence needs a new capture.

# CELL ********************

if globals().get("_review_route") in ("reviewed", "interactive"):
    pass  # Diagnostics cannot enter operational validation, even after repeated checks.
elif "_review_route" in globals() and _review_route != "pipeline":
    raise CaseBlocked("Review did not complete. Stop and start a fresh session.")
elif "notebookutils" not in globals() and CaseID == "" and SmokeMode == "":
    check_inputs()
    print("Offline input checks passed. No case lookup performed.")
else:
    if "notebookutils" not in globals():
        raise CaseBlocked("Case lookup requires an authorized Fabric session.")
    run_validation()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
