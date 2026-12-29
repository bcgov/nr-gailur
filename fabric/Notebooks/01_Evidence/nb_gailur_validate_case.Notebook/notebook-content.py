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
#
# **Purpose:** Check a case and its TANTALIS prefill before evidence preparation or report validation. This notebook does not draft a report.
#
# **No-data review:** In a fresh, unbound direct interactive session, leave `CaseID` blank. Select sections 1–6 once, including the single shared reference, then run only the labelled section 7 cell and stop. **Do not use Run all.** Enter only `PROBE` at the hidden prompt. No edits or additional parameters. The review never reads settings, calls a provider or starts a case. Unexpected bindings block the probe.
#
# **Input:** `CaseID` is a required string of ASCII digits for a case lookup. Preserve leading zeros. The saved default `""` is not a case. A direct pipeline supplies the parameter; an authorized interactive user leaves it blank and enters the ID once at the masked prompt. Never save an ID in source.
#
# **Setup and authority:** Load `nb_gailur_shared` once. `vl_gailur_runtime_settings.AllowedCaseIDs` must be a semicolon-separated string of unique IDs with no empty entries. Eligibility is not authorization. The host supplies identity, purpose, current grants, capture and cutoff. No live provider is bundled.
#
# **Separate interactive registration:** Only with independent approval, use a new session and the section 8 instructions. `registration_services` must confirm a direct session, verified prompt privacy and an existing tracked attempt. Registration validates metadata only. It sends the execution reference and a controlled outcome to the tracking service. Success prints only a validation message and `Matched` or `Absent` after acknowledgement.
#
# **Pipeline:** `trusted_case_request` supplies the request. Preparation and report checks need an exact process grant and independently verified 030 controls, not a staff-selected policy list. On success `notebookutils.notebook.exit` returns JSON to the authorized caller: `Status`, `CaseID`, `EvidenceCaptureID`, `CutoffAt` (ISO 8601 with offset) and `PrefillStatus`, all strings. Do not log this result.
#
# **Limits and retry:** No direct SQL, file writes, extraction or downstream trigger. Stop on invalid context, denied access, inconsistent metadata, failed lookup or missing required tracking. Only a verified empty **template** inventory permits `Absent` for registration or preparation; reporting requires a match. Reauthorize a new linked attempt for unchanged evidence. Changed evidence needs a new capture. No result authorizes processing.
#
# **Offline:** Without `notebookutils`, the blank parameter runs input checks only. It does not validate a case or prove Fabric connectivity.

# MARKDOWN ********************

# ## 1. Case identifier
# Keep this a string. Leading zeros are significant. Do not store operational values in the notebook.

# PARAMETERS CELL ********************

# nb_gailur_validate_case | Pipeline parameter only. Leave blank for the interactive prompt.
CaseID = ""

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

import getpass
import json
import warnings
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


class InputUnavailable(CaseBlocked):
    """A private prompt cannot be provided; never fall back to echoed input."""


if not globals().get("RUNTIME_LIBRARY") or globals().get("CONTRACT_VERSION") != "1" or not all(callable(globals().get(name)) for name in (
    "Capture", "Occurrence", "AccessScope", "ProcessingApproval",
    "require_authorized", "eligible", "shared_readiness", "_approval_reference",
    "allowed_cases", "RegistrationAttempt", "RegistrationReceipt", "RegistrationInventory",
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
    """Return interactive or pipeline only for an unambiguous direct invocation."""
    workspace = context["currentWorkspaceId"]
    if (context["isReferenceRun"] is not False or context.get("parentRunId") or context.get("rootRunId")
            or type(workspace) is not str or not workspace or workspace.strip() != workspace or workspace == "*"):
        raise CaseBlocked(DENIED)
    if context["isForPipeline"] is True and context["isForInteractive"] is False:
        return "pipeline"
    if context["isForPipeline"] is not False or context["isForInteractive"] is not True:
        raise CaseBlocked(DENIED)
    for field in ("userId", "activityId", "currentWorkspaceId"):
        value = context[field]
        if type(value) is not str or not value or value.strip() != value or value == "*":
            raise CaseBlocked(DENIED)
    return "interactive"


# Keep manual input local to the call. Never permit getpass to fall back to echoed input.
def prompt_case_id(prompt: str = "CaseID (hidden): ") -> str:
    """Return the entered text unchanged or stop if hidden input is unavailable."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        try:
            return getpass.getpass(prompt)
        except (EOFError, KeyboardInterrupt):
            failure = CaseCancelled("Input cancelled. No lookup performed.")
        except (getpass.GetPassWarning, OSError, RuntimeError):
            failure = InputUnavailable("Private input is unavailable. No case lookup performed.")
    raise failure from None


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


# Probe only a public test word. A matching response does not prove masking or log privacy.
def probe_private_input() -> str:
    """Check transport with PROBE only; verify masking and retention independently."""
    if "notebookutils" not in globals() or CaseID != "":
        raise CaseBlocked(DENIED)
    try:
        shared_readiness()
        mode = execution_mode(notebookutils.runtime.context)
    except (AttributeError, LookupError, TypeError, RuntimeError):
        mode = None
    if mode != "interactive":
        raise CaseBlocked(DENIED)
    if prompt_case_id("Non-sensitive test only. Enter PROBE: ") != "PROBE":
        raise CaseBlocked("Input probe failed. No lookup performed.")
    return "Probe received. Verify masking and retention separately. No case checked."


# Only a direct pipeline with its own supplied ID may skip the interactive review.
def run_no_data_review() -> str:
    """Report readiness and exercise only the synthetic prompt, or defer a direct pipeline."""
    if "notebookutils" not in globals():
        if CaseID != "":
            raise CaseBlocked(DENIED)
        check_inputs()
        print("Offline input checks passed. No case lookup performed.")
        return "reviewed"
    try:
        mode = execution_mode(notebookutils.runtime.context)
        shared_readiness()
    except (AttributeError, LookupError, TypeError, RuntimeError, OSError):
        mode = None
    if mode == "pipeline":
        if type(CaseID) is not str or not CaseID.isascii() or not CaseID.isdigit():
            raise CaseBlocked(DENIED)
        return "pipeline"
    if (mode != "interactive" or CaseID != "" or "registration_services" in globals()
            or "trusted_case_request" in globals()):
        raise CaseBlocked("No-data review requires a fresh, unbound interactive session and blank CaseID.")
    print(case_readiness())
    print(probe_private_input())
    return "reviewed"


# Registration uses a pre-existing approved audit attempt, never a user-supplied override.
def run_registration(context, services) -> None:
    """Confirm the existing attempt, validate one prompted ID and acknowledge its outcome."""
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
        case_id = prompt_case_id()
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
    except InputUnavailable:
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
        if "_review_route" in globals() and (_review_route != "pipeline" or mode != "pipeline"):
            raise CaseBlocked(DENIED)
        if mode == "interactive":
            if CaseID != "" or "trusted_case_request" in globals():
                raise CaseBlocked(DENIED)
            return run_registration(context, globals().get("registration_services"))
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

# ## 7. No-data readiness and masked input check
# Select the cell below after sections 1–6 in a fresh direct interactive session. Leave `CaseID` blank. Enter only `PROBE`, never a case ID. Expect the readiness summary, missing operational bindings and a probe acknowledgement. A successful match proves input transport only. Independently confirm no echo, saved value, log or snapshot exposure. Clear outputs; stop here. Do not use Run all. If run accidentally, the review guard prevents interactive operations even after a failed or cancelled probe.

# CELL ********************

# Block operational fall-through even if the prompt fails or the operator continues after interruption.
if "_review_route" in globals():
    _review_route = "blocked"
    raise CaseBlocked("Start a fresh session for another review.")
_review_route = "blocked"
_review_route = run_no_data_review()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Operational validation only — separate authorization required
# A direct pipeline supplies its text ID and trusted adapter. For approved interactive registration, start a separate session, load sections 1–6 once, **skip section 7**, then run only the cell below with the independently bound registration service. Never change the code or clear the review guard. Only the approved registration route prompts for a real ID. Stop and reconcile any unconfirmed attempt before a new authorized retry.

# CELL ********************

if globals().get("_review_route") == "reviewed":
    pass  # The interactive review is complete; never enter operational validation.
elif "_review_route" in globals() and _review_route != "pipeline":
    raise CaseBlocked("Review did not complete. Stop and start a fresh session.")
elif "notebookutils" not in globals() and CaseID == "":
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
