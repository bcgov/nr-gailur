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
# **GAILUR-032 / 061 | Case lookup and prefill validation | Integration draft**
# **Purpose:** Check a case and its TANTALIS prefill before evidence preparation or report validation. This notebook does not draft a report.
# **No-case checks:** In a fresh, unbound direct interactive session, leave both parameters blank. Select sections 1–6 once, including the shared reference. Choose 7 for readiness OR skip 7 and choose 7A for settings. Stop there. Default interactive Run all checks readiness only. Neither check prompts, starts tracking, looks up a case or continues into operations.
# **Inputs:** Both strings default to `""`. `CaseID` is the sole business parameter: a direct pipeline must supply ASCII digits, preserving leading zeros. Never save an ID in source. `SmokeMode` selects only `Readiness` or `Settings` for a separately authorized, unbound, noninteractive, nonpipeline direct job with blank `CaseID`. Leave it blank otherwise. No reference or nested runs.
# **Setup and authority:** Load `nb_gailur_shared` once. `vl_gailur_runtime_settings.AllowedCaseIDs` must be a semicolon-separated string of unique IDs with no empty entries. Eligibility is not authorization. The host supplies identity, purpose, current grants, capture and cutoff. No live provider is bundled.
# **Separate interactive registration:** Blocked without an independently verified private input host. In a new approved session follow section 8. `registration_services` must confirm the direct session, input privacy and existing tracked attempt. Registration validates metadata only. It sends the execution reference and a controlled outcome to tracking. Success prints only a validation message and `Matched` or `Absent` after acknowledgement.
# **Pipeline:** `trusted_case_request` supplies the request. Preparation and report checks need an exact process grant and independently verified 030 controls, not a staff-selected policy list. On success `notebookutils.notebook.exit` returns JSON to the authorized caller: `Status`, `CaseID`, `EvidenceCaptureID`, `CutoffAt` (ISO 8601 with offset) and `PrefillStatus`, all strings. Do not log this result.
# **Limits and retry:** No direct SQL, file writes, extraction or downstream trigger. Stop on invalid context, denied access, inconsistent metadata, failed lookup or missing required tracking. Only a verified empty **template** inventory permits `Absent` for registration or preparation; reporting requires a match. Reauthorize a new linked attempt for unchanged evidence. Changed evidence needs a new capture. No result authorizes processing.
# **Offline:** Without `notebookutils`, the blank parameter runs input checks only. It does not validate a case or prove Fabric connectivity.


# MARKDOWN ********************

# ## 1. Case identifier and optional job check
# Supply at most one parameter at runtime. Never edit these defaults. A check cannot grant access.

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

# ## Shared contracts
# Load the shared definitions once in the caller context before creating any records.
# Stop on a missing reference. Do not continue with cached definitions or local imports.

# CELL ********************

%run nb_gailur_shared

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Load validation dependencies and failure messages
# Trim the configured list, never the requested ID. A malformed list invalidates the whole setting.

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

# ## 3. Trusted caller and Bronze receipt
# These types are the integration boundary, not additional notebook parameters.
# The caller supplies an authenticated identity, approved capture, current grants
# and a scoped lookup. The lookup returns metadata only, never file contents.
# For registration, the provider compares the immutable source with independent Bronze observations. Remove only approved, occurrence-specific exclusions from both eligible views. Retained exclusions must still match; never exclude a template.
# Both registration modes require `registration_attempt: RegistrationAttempt`, `expected_receipt: RegistrationReceipt` and `BronzeReceipt.inventory: RegistrationInventory` (default `None` only for other purposes). Verify both metadata views for the current attempt and authorization, including checksum attestations, folders, ancestry, at least one retained original and exactly one reader record per filing. A matching pair of empty views is not evidence. This notebook does not open or hash files.
# For `prepare` and `report`, the trusted host supplies `access_scope` and `execution_id` (nonempty strings), `processing_approval` and independently obtained `verified_approval` (`ProcessingApproval`). These default to `None` for registration only. Bind the exact capture, cutoff, application and review date, purpose, principal, inventory, disclosure, current grants and tracked attempt. Missing, expired or conflicting controls stop the lookup.
# A manual shortlist could miss a provision. Discovery and applicability checks occur separately after authorization. This notebook neither searches the library nor decides authority. A policy or procedure cannot prove a case action.
# The adapter must supply `BronzeReceipt.template_inventory_complete: bool`. Set it to `True`
# only after verifying the full scoped template inventory, even when `templates` is empty.
# Any other value or a missing flag blocks validation before any template is interpreted.
# Lookup timeouts, connection failures and runtime errors are technical failures; permission errors are denials.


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
# A verified empty inventory allows registration and preparation with `Absent`, but blocks reporting.
# Compare the trusted inspection result with the approved template occurrence.
# GAILUR-007 separately verifies the two writable Word targets. There is no blank fallback.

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

# ## 5. Shared validation entry point
# Both modes call `validate_case`. The trusted purpose selects `RegistrationValidated`, `ReadyForPreparation` or `ReadyForReportChecks`. Registration cannot authorize preparation.
# Denied, missing and ambiguous captures return the same failure. Do not log raw exceptions or inputs.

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

# ## 6. Readiness, interactive validation and pipeline entry
# The caller needs the shared notebook definitions and a separately reviewed trusted adapter.
# The adapter resolves the trusted purpose, identity, scoped receipt and grants from the run,
# not from user parameters. Its lookup must not open files or return unscoped metadata.
# GAILUR-072 owns durable `ExecutionRuns` tracking. The interactive host acknowledges the outcome; the pipeline owns its own tracking. This notebook issues no SQL.
# For interactive validation the adapter must independently verify the authenticated developer,
# workspace, current activity, registration grant, case scope and approved audit attempt.
# Only the registration adapter logic is included. The host must supply verified metadata and tracking services.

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


# Read all four active properties once, returning nothing until the entire check passes.
def settings_summary():
    """Return aggregate diagnostics only, never IDs, URLs or destination approval."""
    library = notebookutils.variableLibrary.getLibrary(RUNTIME_LIBRARY)
    count = len(allowed_cases(library.AllowedCaseIDs))
    if not count:
        raise ValueError("Invalid eligibility configuration.")
    return {"AllowedCaseCount": count, "MaxSearchRefinements": search_refinement_limit(library),
            "RefinementType": "Integer", "CitationBase": folder_status(library.SharePointCitationBaseUrl),
            "OutputFolder": folder_status(library.SharePointOutputFolderUrl)}


# Reject a missing business parameter before touching settings or a pipeline adapter.
def require_pipeline_id():
    """Allow only an exact text ID and no diagnostic selection."""
    if (type(SmokeMode) is not str or SmokeMode != "" or type(CaseID) is not str
            or not CaseID.isascii() or not CaseID.isdigit()):
        raise CaseBlocked(DENIED)


# Route once before any settings read. Section 7A rechecks the context before consuming a job selection.
def review_route(section: str) -> str:
    """Permit one isolated check, or defer only a valid direct pipeline to section 8."""
    if type(CaseID) is not str or type(SmokeMode) is not str:
        raise CaseBlocked(DENIED)
    bound = any(name in globals() for name in ("registration_services", "trusted_case_request", "private_case_input"))
    if "notebookutils" not in globals():
        if section != "Readiness" or CaseID or SmokeMode or bound:
            raise CaseBlocked(DENIED)
        check_inputs()
        print("Offline input checks passed. No case lookup performed.")
        return "reviewed"
    try:
        mode = execution_mode(notebookutils.runtime.context)
        if mode == "pipeline":
            shared_readiness()
        else:
            readiness = case_readiness()
    except (AttributeError, LookupError, TypeError, ValueError, RuntimeError, OSError):
        mode = None
    if section == "Readiness" and mode == "pipeline":
        require_pipeline_id()
        return "pipeline"
    if CaseID or bound:
        raise CaseBlocked(DENIED)
    if mode == "unattended" and section == "Readiness" and SmokeMode == "Settings":
        return "settings_pending"
    if not ((mode == "interactive" and SmokeMode == "") or (mode == "unattended" and SmokeMode == section)):
        raise CaseBlocked(DENIED)
    result = {"SmokeMode": section, "Status": "PASS"}
    if section == "Settings":
        result.update(bounded_read(settings_summary))
    if mode == "unattended":
        notebookutils.notebook.exit(json.dumps(result))
    else:
        print(readiness if section == "Readiness" else json.dumps(result))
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
# Select after sections 1–6 in a fresh, unbound direct interactive session with blank parameters. Expect loaded definitions and missing operational bindings. No prompt or settings read. Stop here and clear outputs. A direct Readiness job returns JSON with string fields `SmokeMode=Readiness` and `Status=PASS`. A Settings job defers to 7A. Stop on any failure and discard the session.

# CELL ********************

# Block continuation before checking any context or dependency.
if "_review_route" in globals():
    _review_route = "blocked"
    raise CaseBlocked("Start a fresh session for another review.")
_review_route = "blocked"
_review_route = review_route("Readiness")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7A. Settings only
# For a separately approved settings read, start fresh, run 1–6 with both parameters blank, skip 7 and select only this cell. Stop here. A Settings job selects this check automatically. Wait at most 10 seconds for the same-workspace library. A timeout does not cancel the read: discard the session and reconcile before retrying.
# Interactive output or job exit JSON: `SmokeMode=Settings`, `Status=PASS`, positive integer `AllowedCaseCount`, integer `MaxSearchRefinements` (0–2), `RefinementType=Integer`, and string `CitationBase` and `OutputFolder` statuses. Empty strings mean `NOT CONFIGURED`; `CONFIGURED` indicates syntax only, not access, approval or working links. Compare against the authorized revision separately. No raw values or partial results on failure.

# CELL ********************

# Never turn default Run all or a prior failed check into a settings read.
if "_review_route" not in globals() or _review_route == "settings_pending":
    _job_settings = "_review_route" in globals()
    _review_route = "blocked"
    if (_job_settings and SmokeMode != "Settings") or (not _job_settings and SmokeMode != ""):
        raise CaseBlocked(DENIED)
    _review_route = review_route("Settings")
elif _review_route not in ("reviewed", "pipeline"):
    raise CaseBlocked("Review did not complete. Stop and start a fresh session.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Operational validation only — separate authorization required
# A direct pipeline supplies its text ID and trusted adapter. For approved interactive registration, start fresh with blank parameters, load 1–6 once, **skip both 7 and 7A**, then select this cell only. Require independently bound `registration_services` and a verified session-only `private_case_input(attempt, timeout_seconds)` returning one text ID within 10 seconds. Neither is bundled. No keyboard fallback. Never clear the guard. Reconcile any unconfirmed attempt before a new authorized retry.

# CELL ********************

if globals().get("_review_route") == "reviewed":
    pass  # The interactive review is complete; never enter operational validation.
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
