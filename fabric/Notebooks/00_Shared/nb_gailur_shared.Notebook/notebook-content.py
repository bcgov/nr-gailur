# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_gailur_shared
# Use the same checks for case records, permissions and settings across notebooks.
# - **Load once:** Use `%run nb_gailur_shared` before creating records. Do not run this notebook as a separate job.
# - **Inputs:** Python 3.11 or later. No operator input or extra packages to load. Only operational tracking needs a SQL driver and trusted connection.
# - **Result:** Loading defines types and functions silently. It does not open a case, grant access or write data.
# - **If loading fails:** Stop and start a fresh session. Check readiness in `nb_gailur_validate_case`.


# MARKDOWN ********************

# ## 1. Common checks
# - Check identifiers, paths, timestamps and file hashes before using a record.
# - Stop if a required value is missing or invalid. Never substitute another record.

# CELL ********************

# nb_gailur_shared | Load once per caller session, before creating any contract objects.
# Loading is silent. Only explicit operational tracking calls connect to the restricted database.
"""Shared intake, settings, registration and tracking checks. No case reads or permission grants on load."""

import re
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timezone
from hashlib import sha256
from itertools import chain
from typing import Iterable, Literal, Protocol
from urllib.parse import unquote, urlsplit
from uuid import UUID, uuid4


CONTRACT_VERSION = "1"
POLICY_CATEGORIES = ("Strategic land policies", "General land policies", "Land use policies", "Crown land procedures")


# Reject padding and control characters rather than silently changing source values.
def _text(*values: object) -> None:
    """Require printable, nonempty strings with no surrounding whitespace."""
    if any(type(v) is not str or not v or v != v.strip() or not v.isprintable() for v in values):
        raise ValueError("Expected nonempty, unpadded text.")


# An identifier must name a specific record; a wildcard cannot stand in for one.
def _ids(*values: str) -> None:
    """Validate literal record identifiers without coercing their types."""
    _text(*values)
    if "*" in values:
        raise ValueError("Expected exact identifiers, not wildcards.")


# Reject obvious placeholders. The caller still has to verify the decision independently.
def _approval_reference(value: str) -> None:
    """Check reference syntax, not the existence or authority of the decision."""
    _ids(value)
    if (not any(c.isalnum() for c in value) or "<" in value or ">" in value
            or value.casefold() in {"pending", "pending approval", "tbd", "tbc", "unknown", "none",
                                   "null", "n/a", "na", "not assessed", "not approved", "draft",
                                   "approved", "placeholder", "unverified"}):
        raise ValueError("Expected a controlled approval reference, not a status or placeholder.")


# Policy dates are calendar days, not instants that can shift with a time zone.
def _calendar_date(value: object) -> date:
    """Parse an exact YYYY-MM-DD string without applying a time zone."""
    if type(value) is not str or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ValueError("Expected a calendar date in YYYY-MM-DD format.")
    return date.fromisoformat(value)


# Check literal Bronze path segments before normalization can hide traversal or empty segments.
def _parts(path: str) -> list[str]:
    """Return unmodified segments of a valid relative Bronze path."""
    _text(path)
    parts = path.split("/")
    _text(*parts)
    if any(p.endswith(".") for p in parts) or re.search(r"[\\:?*]|%[0-9a-fA-F]{2}", path):
        raise ValueError("Expected an unescaped, relative Bronze path.")
    return parts


# A retry must name a specific revision rather than whatever is current at retry time.
def _version(value: str) -> None:
    """Reject floating revision labels that cannot be replayed reliably."""
    _text(value)
    if value.casefold() in {"latest", "current", "draft", "*"}:
        raise ValueError("An explicit version is required.")


# Require the canonical lowercase digest and reject the all-zero placeholder.
def _hash(value: str) -> None:
    """Validate digest representation only; verify_sha256 checks the bytes."""
    if type(value) is not str or not re.fullmatch(r"[0-9a-f]{64}", value) or value == "0" * 64:
        raise ValueError("Expected a lowercase SHA-256 digest.")


# Check the approved byte stream before parsing; even line-ending changes affect the digest.
def verify_sha256(original: bytes, expected_hash: str) -> None:
    """Compare original bytes, never a parsed or reserialized representation."""
    _hash(expected_hash)
    if type(original) is not bytes or sha256(original).hexdigest() != expected_hash:
        raise ValueError("Source bytes do not match the pinned hash.")


# Capture cutoffs and activation boundaries must identify unambiguous instants.
def _timestamp(value: datetime) -> None:
    """Require a datetime with a defined UTC offset, not a local wall-clock value."""
    if type(value) is not datetime or value.utcoffset() is None:
        raise ValueError("Expected an offset-aware timestamp.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Runtime settings
# - **Source:** Read only the settings needed for the current step from `vl_gailur_runtime_settings`. There are no defaults.
# - **Eligibility:** `AllowedCaseIDs` is a semicolon-separated string of unique IDs. An invalid list returns an empty set or `False`.
# - **Search:** `MaxSearchRefinements` must be an integer from 0 to 2, or less if the approved limit is lower.
# - **Folders:** Check the syntax of `SharePointCitationBaseUrl` and `SharePointOutputFolderUrl` separately from approval.
# - An empty URL means `NOT CONFIGURED`. The output folder is optional until transfer. Only use approved destinations.

# CELL ********************

RUNTIME_LIBRARY = "vl_gailur_runtime_settings"
MVP_REFINEMENT_CEILING = 2


# This describes the same-workspace library, not a parameter object supplied by an operator.
class RuntimeSettings(Protocol):
    AllowedCaseIDs: str
    SharePointCitationBaseUrl: str
    MaxSearchRefinements: int
    SharePointOutputFolderUrl: str | None


# Reject an incomplete setting before collecting an interactive case identifier.
def allowed_cases(allowed_case_ids: object) -> frozenset[str]:
    """Return distinct configured text IDs, or an empty set for any invalid entry or duplicate."""
    if type(allowed_case_ids) is not str:
        return frozenset()
    entries = [item.strip() for item in allowed_case_ids.split(";")]
    if not all(re.fullmatch(r"[0-9]+", item) for item in entries):
        return frozenset()
    unique = frozenset(entries)
    return unique if len(unique) == len(entries) else frozenset()


# Match one exact text ID. Eligibility is not an access grant or an approved receipt.
def eligible(case_id: object, allowed_case_ids: object) -> bool:
    """Test literal membership without trimming the requested ID or dropping leading zeros."""
    return type(case_id) is str and case_id in allowed_cases(allowed_case_ids)


# The cap limits extra attempts, not mandatory discovery passes. The setting is still required.
def search_refinement_limit(settings: RuntimeSettings, *, approved_ceiling: int = MVP_REFINEMENT_CEILING) -> int:
    """Return the configured integer only if it meets both the approved limit and the system cap."""
    if type(approved_ceiling) is not int or approved_ceiling < 0:
        raise ValueError("An approved search refinement ceiling is required.")
    limit = getattr(settings, "MaxSearchRefinements", None)
    if type(limit) is not int or not 0 <= limit <= min(MVP_REFINEMENT_CEILING, approved_ceiling):
        raise ValueError("MaxSearchRefinements must be an integer within the approved range.")
    return limit


# Syntax alone is safe to inspect without resolving a link or claiming destination approval.
def folder_status(value: object) -> str:
    """Report a blank or well-formed folder setting without disclosing its value."""
    if type(value) is str and value == "":
        return "NOT CONFIGURED"
    if (type(value) is not str
            or not value.isascii() or not value.isprintable() or not value.startswith("https://")
            or re.search(r"[\s\\?#]|%(?![0-9a-fA-F]{2})", value)):
        raise ValueError("Missing, invalid or unapproved SharePoint folder.")
    try:
        parts = urlsplit(value)
        path = unquote(parts.path, errors="strict")
    except ValueError:
        parts = None
    if (parts is None or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.sharepoint\.com", parts.netloc, re.I)
            or not path.isprintable() or re.search(r"%[0-9a-fA-F]{2}|[\\?#:]", path)
            or path.count("/") != parts.path.count("/")
            or any(not segment or segment != segment.strip() or segment.endswith(".")
                   for segment in path.removesuffix("/").split("/")[1:])
            or path in ("", "/") or "/_layouts/" in path.lower() or path.rstrip("/").lower().endswith(".aspx")):
        raise ValueError("Expected a direct, safe SharePoint folder URL.")
    return "CONFIGURED"


# Exact external approval is required in addition to URL syntax; never follow links or redirect.
def _approved_folder(value: object, approved: str) -> str:
    """Return a direct HTTPS folder URL only if it exactly matches the approved destination."""
    if (type(value) is not str or type(approved) is not str or value != approved
            or folder_status(value) != "CONFIGURED"):
        raise ValueError("Missing, invalid or unapproved SharePoint folder.")
    return value


# Only the Word citation resolver may consume this base. It must still verify the actual item and access.
def citation_base_url(settings: RuntimeSettings, *, approved_base: str) -> str:
    """Check the citation base without resolving or reading a document."""
    return _approved_folder(getattr(settings, "SharePointCitationBaseUrl", None), approved_base)


# A missing destination holds only manual transfer. This check never uploads or grants permission.
def review_output_folder_url(settings: RuntimeSettings, *, approved_destination: str) -> str:
    """Require an explicit approved review destination when transfer is requested."""
    return _approved_folder(getattr(settings, "SharePointOutputFolderUrl", None), approved_destination)


# The intake contract version is independent of the two configuration file versions.
@dataclass(frozen=True, kw_only=True)
class _Contract:
    contract_version: str

    # Stop before interpreting fields from an unsupported contract.
    def __post_init__(self) -> None:
        """Require the intake schema version supported by this caller."""
        if type(self.contract_version) is not str or self.contract_version != CONTRACT_VERSION:
            raise ValueError("Unsupported contract version.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Capture and filings
# - **Capture:** The host supplies a `Capture` with text IDs and timestamps that include a UTC offset.
# - **Files:** Keep each `Occurrence` within that capture. Preserve the original path and each attachment's own filename, if supplied.
# - **Relationships:** Match attachments by parent and part IDs, not by filename.

# CELL ********************

# A capture describes the evidence available for one case at a particular cutoff.
@dataclass(frozen=True, kw_only=True)
class Capture(_Contract):
    case_id: str
    evidence_capture_id: str
    captured_at: datetime
    cutoff_at: datetime
    application_type: str
    review_date: date
    intake_reference: str

    # Preserve leading zeros and reject a cutoff later than the capture itself.
    def __post_init__(self) -> None:
        """Validate the scoped case, source receipt and capture timeline."""
        super().__post_init__()
        _ids(self.case_id, self.evidence_capture_id, self.application_type, self.intake_reference)
        if not re.fullmatch("[0-9]+", self.case_id):
            raise ValueError("CaseID must be ASCII digits supplied as text.")
        _timestamp(self.captured_at)
        _timestamp(self.cutoff_at)
        if self.cutoff_at > self.captured_at or type(self.review_date) is not date:
            raise ValueError("Invalid cutoff or review date.")

    # Keep the capture ID in metadata rather than adding it to the Bronze path.
    @property
    def key(self) -> tuple[str, str]:
        """Return the stable case and evidence capture IDs, independent of execution."""
        return self.case_id, self.evidence_capture_id


# Track each filing separately, even when several filings have identical bytes.
@dataclass(frozen=True, kw_only=True)
class Occurrence(_Contract):
    capture: Capture
    occurrence_id: str
    document_id: str
    document_version_id: str
    content_hash: str
    source_path: str
    source_role: Literal["original", "template"]
    document_status: Literal["draft", "final", "superseded", "uncertain"]
    provenance: str
    classification: str
    sensitivity: str
    access_scope: str
    source_modified_at: datetime | None = None
    parent_occurrence_id: str | None = None
    attachment_id: str | None = None
    original_filename: str | None = None

    # Check case boundaries, cutoff, file role and the parent/part identity of attachments.
    def __post_init__(self) -> None:
        """Check one filing; occurrence_chains validates the complete ancestry."""
        super().__post_init__()
        if type(self.capture) is not Capture:
            raise ValueError("Expected a capture.")
        _ids(self.occurrence_id, self.document_id, self.source_role, self.document_status,
             self.provenance, self.classification, self.sensitivity, self.access_scope)
        _version(self.document_version_id)
        _hash(self.content_hash)
        if self.document_status not in ("draft", "final", "superseded", "uncertain"):
            raise ValueError("Invalid document status.")
        if self.source_modified_at is not None:
            _timestamp(self.source_modified_at)
            if self.source_modified_at > self.capture.cutoff_at:
                raise ValueError("Source modification is after cutoff.")
        parts = _parts(self.source_path)
        if len(parts) < 5 or parts[:3] != ["Files", "Cases", self.capture.case_id]:
            raise ValueError("Expected an in-scope case file.")
        if self.source_role == "template":
            if (parts[3] != "Template" or len(parts) != 5 or not re.fullmatch(r".+\.docx", parts[4], re.I)
                    or self.parent_occurrence_id is not None):
                raise ValueError("Expected a direct template document.")
        elif self.source_role != "original" or parts[3] != "Original_Documents":
            raise ValueError("Expected an original document.")
        if self.original_filename is not None:
            if len(_parts(self.original_filename)) != 1:
                raise ValueError("Expected a literal filename, not a path.")
            if self.parent_occurrence_id is None and self.original_filename != parts[-1]:
                raise ValueError("Original filename conflicts with its path.")
        if self.parent_occurrence_id is not None or self.attachment_id is not None:
            if self.parent_occurrence_id is None or self.attachment_id is None:
                raise ValueError("Attachments require both parent and part identifiers.")
            _ids(self.parent_occurrence_id, self.attachment_id)
            if self.parent_occurrence_id == self.occurrence_id:
                raise ValueError("An occurrence cannot contain itself.")

    # Scope the filing ID to its capture so later receipts cannot overwrite its identity.
    @property
    def key(self) -> tuple[str, str, str]:
        """Identify one filing, including duplicate copies at distinct locations."""
        return (*self.capture.key, self.occurrence_id)


# Reconstruct nested attachment paths and reject cycles, missing parents and conflicting versions.
def occurrence_chains(capture: Capture, filings: Iterable[Occurrence]) -> dict[str, tuple[str, ...]]:
    """Return root-to-child IDs for one capture; an attachment retains its root file path."""
    if type(capture) is not Capture:
        raise ValueError("Expected a capture.")
    by_id: dict[str, Occurrence] = {}
    locations = set()
    versions = {}
    for filing in filings:
        if type(filing) is not Occurrence or filing.capture != capture:
            raise ValueError("Occurrence outside capture.")
        location = (filing.source_path, filing.parent_occurrence_id, filing.attachment_id)
        if filing.occurrence_id in by_id or location in locations:
            raise ValueError("Duplicate occurrence or filing location.")
        identity = (filing.document_id, filing.content_hash)
        if versions.setdefault(filing.document_version_id, identity) != identity:
            raise ValueError("Conflicting document version.")
        by_id[filing.occurrence_id] = filing
        locations.add(location)

    chains: dict[str, tuple[str, ...]] = {}
    for key in by_id:
        if key in chains:
            continue
        pending: dict[str, None] = {}
        current = key
        while current not in chains:
            if current in pending:
                raise ValueError("Cyclic occurrence ancestry.")
            pending[current] = None
            parent = by_id[current].parent_occurrence_id
            if parent is None:
                break
            if parent not in by_id or by_id[parent].source_path != by_id[current].source_path:
                raise ValueError("Missing parent or inconsistent container path.")
            current = parent
        chain = chains.get(current, ())
        for child in reversed(pending):
            chain += (child,)
            chains[child] = chain
    return chains



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Evidence locators
# - Identify the exact part of the source that a reviewer can check against a citation.

# CELL ********************

# Link a citation to a location in the original filing, not the generated report.
@dataclass(frozen=True, kw_only=True)
class Locator(_Contract):
    occurrence: Occurrence
    evidence_id: str
    locator_id: str
    preparation_version: str
    kind: Literal["page", "paragraph", "image", "message", "cell"]
    position: int | str
    sheet: str | None = None
    start_offset: int | None = None
    end_offset: int | None = None

    # Check unit and span syntax here; a document reader must verify the location exists.
    def __post_init__(self) -> None:
        """Validate the citation coordinates for the specified source unit."""
        super().__post_init__()
        if type(self.occurrence) is not Occurrence or self.occurrence.source_role != "original":
            raise ValueError("Expected an original filing for evidence.")
        _ids(self.evidence_id, self.locator_id, self.kind)
        _version(self.preparation_version)
        if self.kind == "cell":
            _text(self.sheet)
            if type(self.position) is not str:
                raise ValueError("Expected a cell address.")
            bounds = self.position.split(":")
            if len(bounds) > 2 or not all(re.fullmatch("[A-Z]{1,3}[1-9][0-9]{0,6}", b) for b in bounds):
                raise ValueError("Expected an A1 cell or range.")
            coords = []
            for bound in bounds:
                column = bound.rstrip("0123456789")
                coords.append(((len(column), column), int(bound[len(column):])))
            (left, top), (right, bottom) = coords[0], coords[-1]
            if left > right or top > bottom or right > (3, "XFD") or bottom > 1048576:
                raise ValueError("Invalid cell bounds.")
        elif self.sheet is not None:
            raise ValueError("Sheet requires a cell locator.")
        elif self.kind == "message":
            _text(self.position)
        elif self.kind not in ("page", "paragraph", "image") or type(self.position) is not int or self.position < 1:
            raise ValueError("Expected a one-based source unit.")
        if self.start_offset is not None or self.end_offset is not None:
            if (type(self.start_offset) is not int or type(self.end_offset) is not int
                    or not 0 <= self.start_offset < self.end_offset):
                raise ValueError("Invalid half-open source span.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Processing authority and policy discovery
# - **Approval:** Preparation and reporting require a current `ProcessingApproval` for the capture, scope, dates, inventory, disclosure and audit.
# - **Coverage:** Check every authorized `PolicyVersion`, not just a shortlist. Each `PolicyAssessment` records a decision and its reason.
# - **Review:** After discovery, `require_policies` compares the `PolicyReview` for each requirement with the independent assessment and original snapshot.
# - **Stop** if support is missing, uncertain or superseded. Use the original review for a retry.
# - These checks do not search the library or verify final claims. Selecting a provision neither cites it nor proves that an action took place.

# CELL ********************

# A case may enter preparation without predicting which provisions discovery will find.
@dataclass(frozen=True, kw_only=True)
class ProcessingApproval(_Contract):
    """Proof of processing approval supplied independently of policy discovery and operator input."""

    capture: Capture
    principal_id: str
    purposes: tuple[Literal["prepare", "report"], ...]
    access_scope: str
    approval_reference: str
    inventory_reference: str
    disclosure_reference: str
    execution_id: str
    expires_at: datetime
    authorized: bool
    inventory_verified: bool
    disclosure_confirmed: bool
    audit_ready: bool

    # Match the whole capture, including cutoff, application type, review date and intake reference.
    def require_current(self, capture: Capture, principal_id: str, purpose: str, access_scope: str,
                        execution_id: str) -> None:
        """Reject missing controls, expired authority and replay outside the current operation."""
        _ids(self.principal_id)
        for reference in (self.access_scope, self.approval_reference, self.inventory_reference,
                          self.disclosure_reference, self.execution_id):
            _approval_reference(reference)
        _timestamp(self.expires_at)
        if (type(self.capture) is not Capture or self.capture != capture or self.principal_id != principal_id
                or self.access_scope != access_scope or self.execution_id != execution_id
                or type(self.purposes) is not tuple or purpose not in self.purposes
                or any(p not in ("prepare", "report") for p in self.purposes)
                or self.authorized is not True or self.inventory_verified is not True
                or self.disclosure_confirmed is not True or self.audit_ready is not True
                or datetime.now(timezone.utc) >= self.expires_at):
            raise PermissionError("Processing approval unavailable.")


# A file in the shared policy library is not by itself evidence of case applicability.
@dataclass(frozen=True, kw_only=True)
class PolicyVersion(_Contract):
    """Reusable library edition. The library reference is not a case or processing approval."""

    policy_id: str
    title: str
    provenance: str
    version: str
    source_hash: str
    source_path: str
    effective_from: date
    effective_to: date | None
    approval_reference: str
    superseded_from: date | None = None

    # Keep edition identity independent of the caller, case, retrieval time and review date.
    def __post_init__(self) -> None:
        """Validate a library edition independently of its selection for a case."""
        super().__post_init__()
        _ids(self.policy_id, self.title)
        _approval_reference(self.provenance)
        _approval_reference(self.approval_reference)
        _version(self.version)
        _hash(self.source_hash)
        parts = _parts(self.source_path)
        if (len(parts) != 4 or parts[:2] != ["Files", "Policies"] or parts[2] not in POLICY_CATEGORIES
                or not re.fullmatch(r".+\.pdf", parts[3], re.I)):
            raise ValueError("Expected a direct policy PDF in an approved category.")
        if type(self.effective_from) is not date or (self.effective_to is not None and
                (type(self.effective_to) is not date or self.effective_to < self.effective_from)):
            raise ValueError("Invalid policy interval.")
        if self.superseded_from is not None and type(self.superseded_from) is not date:
            raise ValueError("Invalid supersession date.")

    # Classify direct references from the validated library category, not from the case folder.
    @property
    def source_kind(self) -> str:
        """Distinguish procedures from policies; neither is case evidence."""
        return "Procedure" if self.source_path.split("/")[2] == "Crown land procedures" else "Policy"


# Assessment follows discovery. A selected edition is not necessarily cited in a final claim.
@dataclass(frozen=True, kw_only=True)
class PolicyAssessment:
    """One candidate and rationale for one requirement in a restricted policy review."""

    edition: PolicyVersion
    disposition: Literal["Considered", "Excluded", "Uncertain", "Selected"]
    rationale: str
    clause: str | None = None
    page: int | None = None
    verification_reference: str | None = None
    governing_date: date | None = None
    selection_reason: str | None = None
    governing_date_approval_reference: str | None = None

    # A date override applies to this policy alone and needs its own reason and decision.
    def __post_init__(self) -> None:
        """Require a consistent selection basis and any supporting override fields."""
        if type(self.edition) is not PolicyVersion:
            raise ValueError("Expected an exact policy edition.")
        _approval_reference(self.rationale)
        if self.disposition not in ("Considered", "Excluded", "Uncertain", "Selected"):
            raise ValueError("Unknown policy assessment.")
        if self.disposition == "Selected" or self.clause is not None or self.page is not None:
            _approval_reference(self.clause)
            if type(self.page) is not int or self.page < 1:
                raise ValueError("A provision requires a clause and page.")
        if self.disposition == "Selected":
            _approval_reference(self.verification_reference)
        elif self.verification_reference is not None:
            raise ValueError("A candidate locator alone is not verification.")
        if self.selection_reason is not None:
            _text(self.selection_reason)
        if self.governing_date is None:
            if self.governing_date_approval_reference is not None:
                raise ValueError("Date approval requires a governing date.")
        else:
            if (type(self.governing_date) is not date or self.selection_reason is None
                    or self.governing_date_approval_reference is None):
                raise ValueError("A governing date requires a calendar date, reason and approval reference.")
            _approval_reference(self.governing_date_approval_reference)
            if self.governing_date_approval_reference in (self.edition.approval_reference, self.verification_reference):
                raise ValueError("A governing date needs a separate approval.")


# Scope a post-discovery comparison to one report requirement, not an upfront processing list.
@dataclass(frozen=True, kw_only=True)
class PolicyReview(_Contract):
    """Immutable assessments for an authorized library snapshot, not a processing grant."""

    capture: Capture
    report_run_id: str
    section_id: str
    requirement_id: str
    subject_id: str
    access_scope: str
    snapshot_reference: str
    approval_reference: str
    policies: tuple[PolicyAssessment, ...]

    # Review all authorized editions, but never use competing editions of a policy silently.
    def __post_init__(self) -> None:
        """Keep distinct clauses while rejecting duplicate locations and conflicting edition facts."""
        super().__post_init__()
        if type(self.capture) is not Capture or type(self.policies) is not tuple or not self.policies:
            raise ValueError("Expected a capture and complete immutable policy review.")
        require_requirement_id(self.section_id, self.requirement_id)
        _ids(self.report_run_id, self.subject_id)
        _approval_reference(self.access_scope)
        _approval_reference(self.snapshot_reference)
        _approval_reference(self.approval_reference)
        seen = set()
        editions = {}
        selected = {}
        path_hashes = {}
        for pin in self.policies:
            if type(pin) is not PolicyAssessment:
                raise ValueError("Expected a policy assessment.")
            edition = pin.edition
            key = (edition.source_kind, edition.policy_id, edition.version)
            location = (key, pin.clause, pin.page)
            if location in seen:
                raise ValueError("Duplicate provision assessment.")
            seen.add(location)
            if editions.setdefault(key, edition) != edition:
                raise ValueError("Conflicting edition metadata.")
            if pin.disposition == "Selected":
                choice = (edition, pin.governing_date or self.capture.review_date,
                          pin.governing_date_approval_reference)
                if selected.setdefault(key[:2], choice) != choice:
                    raise ValueError("Conflicting selected editions or governing dates.")
            if pin.governing_date_approval_reference == self.approval_reference:
                raise ValueError("A governing date needs a separate approval.")
            if path_hashes.setdefault(edition.source_path, edition.source_hash) != edition.source_hash:
                raise ValueError("Conflicting hashes for one policy path.")

    # Require exact receipt fields so a changed capture cannot inherit an earlier decision.
    @classmethod
    def from_record(cls, capture: Capture, record: dict[str, object]) -> "PolicyReview":
        """Decode post-discovery facts, never a legacy shortlist or a self-issued approval."""
        if type(capture) is not Capture or type(record) is not dict:
            raise ValueError("Expected a capture and policy decision record.")
        scope = {
            "CaseID": capture.case_id, "EvidenceCaptureID": capture.evidence_capture_id,
            "CapturedAt": capture.captured_at.isoformat(), "CutoffAt": capture.cutoff_at.isoformat(),
            "IntakeReference": capture.intake_reference,
            "ApplicationType": capture.application_type, "ReviewDate": capture.review_date.isoformat(),
        }
        if (record.keys() != scope.keys() | {"ContractVersion", "ReportRunID", "SectionID", "RequirementID",
                                             "SubjectEntityID", "AccessScope", "AuthorizedLibrarySnapshot",
                                             "ApprovalReference", "Policies"}
                or any(record[k] != v for k, v in scope.items())):
            raise ValueError("Invalid policy decision fields or capture scope.")
        version = record["ContractVersion"]
        reference = record["ApprovalReference"]
        rows = record["Policies"]
        if type(rows) is not list:
            raise ValueError("Policies must be an array.")
        pins = []
        required = {"PolicyID", "Title", "Provenance", "Disposition", "Rationale", "Version", "SourceHash", "SourcePath",
                    "EffectiveFrom", "EffectiveTo", "EditionApprovalReference"}
        optional = {"GoverningDate", "SelectionReason", "GoverningDateApprovalReference",
                    "SupersededFrom", "Clause", "Page", "VerificationReference"}
        for row in rows:
            if type(row) is not dict or not required <= row.keys() <= required | optional:
                raise ValueError("Invalid policy selection fields.")
            end = row["EffectiveTo"]
            edition = PolicyVersion(
                contract_version=version, title=row["Title"], provenance=row["Provenance"],
                policy_id=row["PolicyID"], version=row["Version"], source_hash=row["SourceHash"],
                source_path=row["SourcePath"], approval_reference=row["EditionApprovalReference"],
                effective_from=_calendar_date(row["EffectiveFrom"]),
                effective_to=None if end is None else _calendar_date(end),
                superseded_from=_calendar_date(row["SupersededFrom"]) if "SupersededFrom" in row else None,
            )
            pins.append(PolicyAssessment(
                edition=edition, disposition=row["Disposition"], rationale=row["Rationale"],
                clause=row.get("Clause"), page=row.get("Page"), verification_reference=row.get("VerificationReference"),
                governing_date=_calendar_date(row["GoverningDate"]) if "GoverningDate" in row else None,
                selection_reason=row.get("SelectionReason"),
                governing_date_approval_reference=row.get("GoverningDateApprovalReference"),
            ))
        return cls(contract_version=version, capture=capture, report_run_id=record["ReportRunID"],
                   section_id=record["SectionID"], requirement_id=record["RequirementID"],
                   subject_id=record["SubjectEntityID"], access_scope=record["AccessScope"],
                   snapshot_reference=record["AuthorizedLibrarySnapshot"],
                   approval_reference=reference, policies=tuple(pins))


# Compare against independent authority and the entire accessible snapshot, never just ranked hits.
def require_policies(capture: Capture, review: PolicyReview, authorized: Iterable[PolicyVersion], *,
                     verified_decision: PolicyReview, retry: PolicyReview | None = None) -> None:
    """Check post-discovery coverage and selected provisions. This neither cites nor authorizes a claim."""
    if type(capture) is not Capture or type(review) is not PolicyReview or review.capture != capture:
        raise ValueError("Missing policy review or wrong capture.")
    if type(verified_decision) is not PolicyReview or verified_decision != review:
        raise ValueError("Policy review does not match the verified decision.")
    if retry is not None and (type(retry) is not PolicyReview or retry != review):
        raise ValueError("Retry requires the original policy snapshot and assessment.")
    remaining = {pin.edition for pin in review.policies}
    for policy in authorized:
        if type(policy) is not PolicyVersion or policy not in remaining:
            raise ValueError("Policy edition does not match the reviewed snapshot.")
        remaining.remove(policy)
    if remaining:
        raise ValueError("Missing required library edition.")
    for pin in review.policies:
        if pin.disposition in ("Uncertain", "Considered"):
            raise ValueError("Unresolved provision; withhold conclusion for officer review.")
        if pin.disposition == "Selected":
            policy = pin.edition
            governing_date = pin.governing_date or capture.review_date
            if (policy.effective_from > governing_date
                    or (policy.effective_to is not None and policy.effective_to < governing_date)
                    or (policy.superseded_from is not None and governing_date >= policy.superseded_from)):
                raise ValueError("Policy is not effective on its governing date.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Rule pairs and Silver history
# - **New selection:** Supply compatible rule pairs, Silver history and a selection time. Leave `retry=None`.
# - **Result:** A tuple of `RuleReference` records identifies the versions, hashes and section keys.
# - **Retry:** Reuse the exact prior selection rather than the latest rules.

# CELL ********************

RULE_SOURCE_PATHS = (
    "Files/Configuration/LURSectionRequirements/LUR_business_configuration.json",
    "Files/Configuration/LURSectionRequirements/LUR_technical_configuration.json",
)


# Identify the business and technical files independently, even when their version labels coincide.
@dataclass(frozen=True, kw_only=True)
class RulePair(_Contract):
    """Independent file identities. A well-formed pair is not a compatibility decision."""

    business_rule_version: str
    technical_rule_version: str
    business_schema_version: str
    technical_schema_version: str
    business_source_hash: str
    technical_source_hash: str

    # Check the supported schema combination separately from each file's revision and digest.
    def __post_init__(self) -> None:
        """Validate both file identities without assuming equal revision labels."""
        super().__post_init__()
        for version in (self.business_rule_version, self.technical_rule_version):
            _text(version)
            if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)+", version):
                raise ValueError("Expected a dotted rule version string without a prefix.")
        _text(self.business_schema_version, self.technical_schema_version)
        if (self.business_schema_version, self.technical_schema_version) != ("1.2", "1.2"):
            raise ValueError("Unsupported business and technical schema combination.")
        _hash(self.business_source_hash)
        _hash(self.technical_source_hash)

    # Require an explicitly accepted combination and reject changed bytes under a reused file version.
    def require_compatible(self, *, compatible: Iterable["RulePair"], history: Iterable["RulePair"]) -> None:
        """The caller supplies the trusted compatibility list and complete retained file history."""
        decisions = tuple(compatible)
        if not any(type(candidate) is RulePair and self == candidate for candidate in decisions):
            raise ValueError("No compatibility decision for this exact rule pair.")
        for prior in chain(decisions, history):
            if type(prior) is not RulePair:
                raise ValueError("Invalid rule history.")
            if (self.business_rule_version == prior.business_rule_version
                    and self.business_source_hash != prior.business_source_hash):
                raise ValueError("Business version reused with different bytes.")
            if (self.technical_rule_version == prior.technical_rule_version
                    and self.technical_source_hash != prior.technical_source_hash):
                raise ValueError("Technical version reused with different bytes.")

    # Check business then technical in fixed order; stable paths alone cannot identify the release.
    def verify_sources(self, *, source_paths: tuple[str, str], business: bytes, technical: bytes) -> None:
        """Require both stable source paths and both original byte streams to match their pins."""
        if source_paths != RULE_SOURCE_PATHS:
            raise ValueError("Expected the two stable Bronze configuration paths in order.")
        verify_sha256(business, self.business_source_hash)
        verify_sha256(technical, self.technical_source_hash)


# Enforce section ownership and the uppercase underscore format before joining the two files.
def require_requirement_id(section_id: str, requirement_id: str) -> None:
    """Reject malformed question keys and cross-section references."""
    _text(section_id, requirement_id)
    if (not re.fullmatch("[A-P]", section_id)
            or not re.fullmatch(section_id + r"_[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)*", requirement_id)):
        raise ValueError("Expected a requirement ID for the selected section.")


# Each activation gets a fresh section key, including a rollback to previously used rules.
@dataclass(frozen=True, kw_only=True)
class SilverRuleSection:
    """Identity projection of an immutable Silver row, not its stored rule content."""

    pair: RulePair
    section_id: str
    section_requirement_key: str
    requirement_ids: tuple[str, ...]
    valid_from: datetime
    valid_to: datetime | None
    is_current: bool

    # Check unique questions and an inclusive start, exclusive end and consistent current flag.
    def __post_init__(self) -> None:
        """Validate a single section activation before checking for overlapping history."""
        if type(self.pair) is not RulePair or type(self.requirement_ids) is not tuple or not self.requirement_ids:
            raise ValueError("Expected a rule pair and immutable section requirements.")
        _ids(self.section_requirement_key)
        for key in self.requirement_ids:
            require_requirement_id(self.section_id, key)
        if len(set(self.requirement_ids)) != len(self.requirement_ids):
            raise ValueError("Duplicate requirement ID.")
        _timestamp(self.valid_from)
        if self.valid_to is not None:
            _timestamp(self.valid_to)
            if self.valid_to <= self.valid_from:
                raise ValueError("Invalid Silver activation interval.")
        if self.is_current is not (self.valid_to is None):
            raise ValueError("IsCurrent disagrees with the activation interval.")


# Remember the exact Silver row and selection instant used for one question in a report.
@dataclass(frozen=True, kw_only=True)
class RuleReference:
    """A run pin remains stable when an open Silver interval subsequently closes."""

    pair: RulePair
    section_id: str
    requirement_id: str
    section_requirement_key: str
    selected_at: datetime

    # Reject incomplete references before comparing them with the original run receipt.
    def __post_init__(self) -> None:
        """Check the section key, requirement and selection time for replay."""
        if type(self.pair) is not RulePair:
            raise ValueError("Expected a rule pair.")
        require_requirement_id(self.section_id, self.requirement_id)
        _ids(self.section_requirement_key)
        _timestamp(self.selected_at)


# Select one complete activation; retries must reproduce the original keys, time and file identities.
def select_rule_references(*, selected_at: datetime, requirements: dict[str, tuple[str, ...]],
                           rows: Iterable[SilverRuleSection], compatible: Iterable[RulePair],
                           retry: tuple[RuleReference, ...] | None = None) -> tuple[RuleReference, ...]:
    """The caller supplies current independently authorized compatible pairs, not library settings."""
    _timestamp(selected_at)
    if type(requirements) is not dict or not requirements:
        raise ValueError("Expected required sections.")
    history = tuple(rows)
    if any(type(row) is not SilverRuleSection for row in history):
        raise ValueError("Invalid Silver rule history.")
    if len({row.section_requirement_key for row in history}) != len(history):
        raise ValueError("Reused Silver section key.")

    selected = {}
    previous = {}
    for row in sorted(history, key=lambda r: r.valid_from):
        # Validate the full history before filtering to the caller's report sections.
        prior = previous.get(row.section_id)
        if prior is not None and (prior.valid_to is None or prior.valid_to > row.valid_from):
            raise ValueError("Overlapping Silver activation intervals.")
        previous[row.section_id] = row
        if row.section_id not in requirements:
            continue
        if row.valid_from <= selected_at and (row.valid_to is None or selected_at < row.valid_to):
            if retry is None and not row.is_current:
                raise ValueError("Inactive rule section.")
            selected[row.section_id] = row
    activations = {(row.pair, row.valid_from, row.valid_to) for row in selected.values()}
    if selected.keys() != requirements.keys() or len(activations) != 1:
        raise ValueError("Missing or mixed Silver activation.")
    pair, _, _ = activations.pop()
    pair.require_compatible(compatible=compatible, history=(row.pair for row in history))

    refs = []
    for section_id, keys in requirements.items():
        row = selected[section_id]
        if (type(keys) is not tuple or not all(type(key) is str for key in keys)
                or len(keys) != len(row.requirement_ids) or set(keys) != set(row.requirement_ids)):
            raise ValueError("Requirement IDs do not match the selected section.")
        refs.extend(RuleReference(pair=pair, section_id=section_id, requirement_id=key,
                                  section_requirement_key=row.section_requirement_key, selected_at=selected_at)
                    for key in keys)
    if retry is not None:
        if (type(retry) is not tuple or len(retry) != len(refs)
                or not all(type(ref) is RuleReference for ref in retry) or set(retry) != set(refs)):
            raise ValueError("Retry does not match the original selection receipt.")
        return retry
    return tuple(refs)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Authorization
# - Require current `AccessScope` grants for the exact user, action and capture. These checks never grant access.

# CELL ********************

# Describe one principal's requested action on a capture or an individual filing.
@dataclass(frozen=True, kw_only=True)
class AccessScope(_Contract):
    principal_id: str
    action: Literal["register", "process", "open", "retrieve"]
    capture: Capture
    occurrence: Occurrence | None = None

    # Opening or retrieving needs a filing; only original evidence is eligible for retrieval.
    def __post_init__(self) -> None:
        """Validate the requested operation and its target, not the principal's entitlement."""
        super().__post_init__()
        _ids(self.principal_id, self.action)
        if type(self.capture) is not Capture or self.action not in ("register", "process", "open", "retrieve"):
            raise ValueError("Invalid access scope.")
        if self.occurrence is not None:
            if type(self.occurrence) is not Occurrence or self.occurrence.capture != self.capture:
                raise ValueError("Inconsistent access scope.")
            if self.action == "retrieve" and self.occurrence.source_role != "original":
                raise ValueError("Invalid retrieval scope.")
        elif self.action in ("open", "retrieve"):
            raise ValueError("A filing is required.")


# Deny missing, ambiguous or mismatched grants without revealing which records exist.
def require_authorized(request: AccessScope, grants: Iterable[AccessScope] | None) -> None:
    """Require one exact match in independently supplied current grants. No inheritance."""
    if type(request) is not AccessScope or grants is None:
        raise PermissionError("Access denied.")
    matches = 0
    for grant in grants:
        if type(grant) is not AccessScope:
            raise PermissionError("Access denied.")
        if grant == request:
            matches += 1
    if matches != 1:
        raise PermissionError("Access denied.")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Registration and tracking
# - **Inputs:** The host supplies a `RegistrationAttempt` and `RegistrationServices` for the authorized session.
# - **Comparison:** Match source and observed `ManifestMetadata` for the same capture, execution and authorization.
# - Compare files, folders, reader records and checksums by key, not count. Check template access separately.
# - **Result:** The helpers build a registration request and use host services to confirm the outcome. Never report success without acknowledgement.
# - **Retry:** Reconcile any unconfirmed attempt. Start a fresh session with a new authorized attempt. Changed evidence needs a new capture.

# CELL ********************

# The restricted service confirms an existing attempt before the notebook accepts any case input.
@dataclass(frozen=True, kw_only=True)
class RegistrationAttempt:
    execution_id: str
    principal_id: str
    workspace_id: str
    activity_id: str
    approval_reference: str
    expires_at: datetime
    authorized: bool
    tracking_ready: bool
    prompt_verified: bool

    # A pipeline also needs a tracked attempt, but must never prompt for an identifier.
    def require_active(self) -> None:
        """Require a current host-approved attempt before and after a metadata read."""
        _approval_reference(self.execution_id)
        _approval_reference(self.approval_reference)
        _ids(self.principal_id, self.workspace_id, self.activity_id)
        _timestamp(self.expires_at)
        if self.authorized is not True or self.tracking_ready is not True or self.expires_at <= datetime.now(timezone.utc):
            raise PermissionError("Registration unavailable.")

    # Bind the independently authenticated session to the direct interactive Fabric activity.
    def require_current(self, context) -> None:
        """Reject stale, untracked or nested sessions before prompting or looking up a case."""
        self.require_active()
        if (self.prompt_verified is not True
                or self.principal_id != context["userId"] or self.workspace_id != context["currentWorkspaceId"]
                or self.activity_id != context["activityId"] or context["isForInteractive"] is not True
                or context["isForPipeline"] is not False or context["isReferenceRun"] is not False
                or context.get("parentRunId") or context.get("rootRunId")):
            raise PermissionError("Registration unavailable.")


# Registration consumes the verified facts; it never reads original bytes to reconstruct them.
@dataclass(frozen=True, kw_only=True)
class FileFacts:
    occurrence_id: str
    size_bytes: int
    file_format: str
    expected_reader: str | None
    record_category: str
    artifact_type: str
    state: Literal["available", "unsupported", "unreadable", "unknown"]
    document_date: date | None = None
    effective_date: date | None = None

    # Preserve zero length for disposition; an unknown length is not zero.
    def __post_init__(self) -> None:
        """Validate one occurrence's reader state, size and optional calendar dates."""
        _ids(self.occurrence_id, self.file_format, self.record_category, self.artifact_type)
        if self.expected_reader is not None:
            _ids(self.expected_reader)
        if type(self.size_bytes) is not int or not 0 <= self.size_bytes < 2**63:
            raise ValueError("Missing or invalid byte count.")
        if self.state not in ("available", "unsupported", "unreadable", "unknown"):
            raise ValueError("Unknown reader state.")
        for day in (self.document_date, self.effective_date):
            if day is not None and type(day) is not date:
                raise ValueError("Expected a calendar date or null.")


# Each side must independently attest complete enumeration and hashes over its original bytes.
@dataclass(frozen=True, kw_only=True)
class ManifestMetadata:
    capture: Capture
    folders: tuple[str, ...]
    facts: tuple[FileFacts, ...]
    complete: bool
    checksums_verified: bool


# Validate either side independently before comparing it. Duplicate keys must not be overwritten.
def manifest_index(capture: Capture, files: tuple[Occurrence, ...], metadata: ManifestMetadata):
    """Return filings, facts, validated chains, listed folders and populated folders for one side."""
    if (type(files) is not tuple or type(metadata) is not ManifestMetadata or type(metadata.capture) is not Capture
            or metadata.capture != capture or metadata.complete is not True
            or metadata.checksums_verified is not True or type(metadata.folders) is not tuple
            or type(metadata.facts) is not tuple):
        raise ValueError("Incomplete manifest or unverified checksums.")
    chains = occurrence_chains(capture, files)
    by_id = {f.occurrence_id: f for f in files}
    if any(type(f) is not FileFacts for f in metadata.facts):
        raise ValueError("Invalid file metadata.")
    facts = {f.occurrence_id: f for f in metadata.facts}
    if len(facts) != len(metadata.facts) or facts.keys() != by_id.keys():
        raise ValueError("Missing, extra or conflicting file metadata.")
    sizes = {}
    for filing in files:
        size = facts[filing.occurrence_id].size_bytes
        if sizes.setdefault(filing.content_hash, size) != size:
            raise ValueError("Conflicting lengths for identical content.")
    for folder in metadata.folders:
        _parts(folder)
    folders = set(metadata.folders)
    if len(folders) != len(metadata.folders):
        raise ValueError("Duplicate folder path.")
    paths = {f.source_path.split("/", 4)[4] for f in files
             if f.source_role == "original" and f.parent_occurrence_id is None}
    if paths & folders:
        raise ValueError("File and folder path collision.")
    occupied = {path.rsplit("/", 1)[0] for path in folders | paths if "/" in path}
    if not occupied <= folders:
        raise ValueError("Incomplete parent folder listing.")
    return by_id, facts, chains, folders, occupied


# Only a root's basename can be read from the outer path. An unnamed part stays unnamed.
def original_filename(filing: Occurrence) -> str | None:
    """Return the literal root filename or the native part name, if recorded."""
    if filing.parent_occurrence_id is not None:
        return filing.original_filename
    return filing.source_path.rsplit("/", 1)[-1]


# Inspect the part's own facts even inside a readable container.
def file_issue(filing: Occurrence, facts: FileFacts) -> str | None:
    """Return the disposition code that prevents an item from entering the eligible view."""
    name = (original_filename(filing) or "").casefold()
    fmt = facts.file_format.casefold().lstrip(".")
    if (name in ("thumbs.db", ".ds_store", "desktop.ini") or name.startswith("~$") or name.endswith(".tmp")
            or fmt in ("tmp", "temporary", "system") or facts.artifact_type.casefold() in ("temporary", "system")):
        return "SYSTEM_OR_TEMPORARY"
    if facts.size_bytes == 0:
        return "EMPTY_FILE"
    if facts.state != "available":
        return facts.state.upper()
    if fmt in ("", "unknown", "unidentified", "unsupported", "n/a"):
        return "UNKNOWN_FORMAT" if fmt != "unsupported" else "UNSUPPORTED"
    if facts.expected_reader is None or facts.expected_reader.casefold() in ("unknown", "none", "n/a"):
        return "MISSING_READER"
    return None


# One independently scoped receipt supplies the expected inventory, not a folder-derived guess.
@dataclass(frozen=True, kw_only=True)
class RegistrationReceipt:
    execution_id: str
    capture: Capture
    grants: tuple[AccessScope, ...]
    expected_files: tuple[Occurrence, ...]
    source_metadata: ManifestMetadata
    authorization_reference: str


# The provider returns a complete metadata snapshot and prior inspection facts, never file bodies.
@dataclass(frozen=True, kw_only=True)
class RegistrationInventory:
    execution_id: str
    authorization_reference: str
    capture: Capture
    case_folder: str
    files: tuple[Occurrence, ...]
    complete: bool
    template_inventory_complete: bool
    inspected_prefills: tuple
    observed_metadata: ManifestMetadata


# Registration and reconciliation must agree on the exact receipt before reading a scoped inventory.
def scoped_receipt(receipts: tuple[RegistrationReceipt, ...], *, execution_id: str,
                   principal_id: str, case_id: str) -> RegistrationReceipt:
    """Return the sole receipt matching this attempt, case and exact registration grant."""
    if type(receipts) is not tuple or len(receipts) != 1 or type(receipts[0]) is not RegistrationReceipt:
        raise PermissionError("Registration unavailable.")
    receipt = receipts[0]
    capture = receipt.capture
    if (receipt.execution_id != execution_id or type(capture) is not Capture
            or capture.case_id != case_id or type(receipt.grants) is not tuple
            or type(receipt.expected_files) is not tuple):
        raise PermissionError("Registration unavailable.")
    grant = AccessScope(contract_version=CONTRACT_VERSION, principal_id=principal_id,
                        action="register", capture=capture)
    require_authorized(grant, receipt.grants)
    return receipt


# A complete metadata read is required even when the template folder is empty.
def require_scoped_inventory(capture: Capture, observed: RegistrationInventory, *,
                             execution_id: str, authorization_reference: str) -> None:
    """Require complete case and template listings before comparing individual filings."""
    if (type(observed) is not RegistrationInventory or type(observed.capture) is not Capture
            or observed.execution_id != execution_id or observed.authorization_reference != authorization_reference
            or observed.capture != capture or observed.case_folder != f"Files/Cases/{capture.case_id}/"
            or observed.complete is not True or observed.template_inventory_complete is not True
            or type(observed.files) is not tuple or type(observed.inspected_prefills) is not tuple):
        raise PermissionError("Registration unavailable.")


# A matching empty pair, partial facts or an unresolved disposition cannot prove scope.
def eligible_manifest(receipt: RegistrationReceipt, attempt: RegistrationAttempt):
    """Index the reconciled source and verify current grants for registration and each prefill."""
    if type(attempt) is not RegistrationAttempt or type(receipt) is not RegistrationReceipt:
        raise PermissionError("Registration unavailable.")
    attempt.require_active()
    if type(receipt.capture) is not Capture or receipt.authorization_reference != attempt.approval_reference:
        raise PermissionError("Registration unavailable.")
    scoped_receipt((receipt,), execution_id=attempt.execution_id, principal_id=attempt.principal_id,
                   case_id=receipt.capture.case_id)
    expected = manifest_index(receipt.capture, receipt.expected_files, receipt.source_metadata)
    files, facts = expected[:2]
    if (not any(f.source_role == "original" for f in files.values())
            or any(file_issue(f, facts[key]) for key, f in files.items())):
        raise PermissionError("Registration unavailable.")
    for filing in files.values():
        if filing.source_role == "template":
            require_authorized(AccessScope(contract_version=CONTRACT_VERSION, principal_id=attempt.principal_id,
                                           action="open", capture=receipt.capture, occurrence=filing), receipt.grants)
    return expected


# These operations must be bound by the trusted host, not supplied as notebook parameters.
class RegistrationServices(Protocol):
    # Resolve one existing authorized attempt; no local ID generation or implicit audit opt-out.
    def confirm_attempt(self, context) -> RegistrationAttempt:
        """Authenticate the direct activity and identify its approved tracking record."""
        ...

    # Return only receipts authorized for this identity, activity and exact requested case.
    def authorized_receipts(self, attempt: RegistrationAttempt, case_id: str) -> tuple[RegistrationReceipt, ...]:
        """Supply current grants and the source-derived expected inventory for one text ID."""
        ...

    # Restrict the read to the approved capture, never a scan of other case folders.
    def read_inventory(self, attempt: RegistrationAttempt, capture: Capture, *, prefill_type: type) -> RegistrationInventory:
        """Return verified observations and prefill facts using the caller's shared types."""
        ...

    # Require acknowledgement of the controlled outcome on the original restricted attempt.
    def confirm_outcome(self, execution_id: str, code: str) -> bool:
        """Return True only after the restricted service confirms the recorded outcome."""
        ...


VALIDATION_OUTCOMES = ("VALIDATED", "DENIED", "TECHNICAL_FAILURE", "INVALID_PREFILL", "CANCELLED")


# Send only approved outcome codes to tracking, never exception text, input values or paths.
def confirm_validation_outcome(services: RegistrationServices, attempt: RegistrationAttempt, code: str) -> None:
    """Submit a controlled status for the existing attempt; stop if tracking is unconfirmed."""
    if type(code) is not str or code not in VALIDATION_OUTCOMES:
        raise ValueError("Unknown validation outcome.")
    if type(attempt) is not RegistrationAttempt or attempt.tracking_ready is not True:
        raise PermissionError("Tracking unavailable.")
    _confirm_outcome(services, attempt.execution_id, code)


# Keep the conditional write common without accepting a technical listing as registration authority.
def _confirm_outcome(services, execution_id: str, code: str) -> None:
    """Require an explicit acknowledgement from the existing attempt's writer."""
    _approval_reference(execution_id)
    if services.confirm_outcome(execution_id, code) is not True:
        raise PermissionError("Tracking not confirmed.")


# Construct only a registration request. The caller's normal validator still enforces grants and scope.
def trusted_registration_request(services: RegistrationServices, attempt: RegistrationAttempt,
                                 context, case_id: str, *, request_type: type, receipt_type: type,
                                 prefill_type: type):
    """Build a registration-only request with a deferred, exact inventory and prefill comparison."""
    if type(attempt) is not RegistrationAttempt or type(case_id) is not str or not re.fullmatch("[0-9]+", case_id):
        raise PermissionError("Registration unavailable.")
    attempt.require_current(context)
    receipts = services.authorized_receipts(attempt, case_id)
    receipt = scoped_receipt(receipts, execution_id=attempt.execution_id,
                             principal_id=attempt.principal_id, case_id=case_id)
    capture = receipt.capture

    # Defer even the metadata read until the common validator has checked the exact request.
    def lookup(selected: Capture) -> tuple:
        """Return an independent inventory for the case validator to compare with the receipt."""
        attempt.require_current(context)
        if selected != capture:
            raise PermissionError("Registration unavailable.")
        observed = services.read_inventory(attempt, capture, prefill_type=prefill_type)
        attempt.require_current(context)
        if type(observed) is not RegistrationInventory:
            raise PermissionError("Registration unavailable.")
        return (receipt_type(capture=capture, case_folder=observed.case_folder,
                             template_inventory_complete=observed.template_inventory_complete,
                             templates=observed.inspected_prefills, inventory=observed),)

    return request_type(purpose="register", principal_id=attempt.principal_id, capture=capture,
                        grants=receipt.grants, lookup=lookup, registration_attempt=attempt, expected_receipt=receipt,
                        manual_workspace_id=attempt.workspace_id,
                        manual_activity_id=attempt.activity_id, manual_execution_id=attempt.execution_id,
                        manual_approval_reference=attempt.approval_reference, manual_audit_ready=True)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. Track a technical attempt
# - **Start:** Call `track_execution` with the bound writer, its attempt and matching `ExecutionRun`. Omit `outcome` for a new start. Confirm the stored start before any lookup.
# - **Finish:** Supply the same start and one controlled outcome. The writer confirms the change and returns the stored attempt. Verify the restricted receipt before success.
# - **Automatic discovery:** A fresh listing without a parent or retry can omit authorization references. Leave capture, section and report empty. Only discovery can use its execution ID as a technical receipt.
# - **Supervised inventory:** Start a fresh standalone interactive attempt without a reference. Bind a new capture before append. A read-only replay must match both stored projections and the prior SQL receipt without reserving a write. Linked recovery still needs a reference.
# - **Timing:** Use the UTC start and end times for duration. Keep capture, report, parent and retry references separate. Never log a case number or raw error.
# - **Stop:** A denial, cancellation, failure or uncertain acknowledgement stops work. Reconcile manually. Only a new linked attempt with fresh authority may retry.
# - **Limits:** Loading, readiness and settings checks do not connect, create attempts or grant access.

# CELL ********************

# Restrict tracking to opaque references supplied by the trusted caller, never user input.
def _execution_reference(value: str, *, limit: int = 128) -> None:
    """Reject free text, paths, placeholders, numeric case values and raw digests."""
    _approval_reference(value)
    if (len(value) > limit or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", value)
            or value.isdigit() or re.fullmatch(r"[a-fA-F0-9]{64}", value)):
        raise ValueError("Invalid tracking reference.")


# This is a restricted readback value, not a database definition or an authorization source.
@dataclass(frozen=True, kw_only=True, repr=False)
class ExecutionRun:
    """One technical attempt. The trusted caller supplies UTC start; the writer confirms the end."""

    execution_id: str
    stage: Literal["register", "discovery", "inventory", "prepare", "report", "section"]
    mode: Literal["interactive", "pipeline"]
    principal_ref: str
    activity_ref: str
    authorization_ref: str | None
    started_at: datetime
    capture_id: str | None = None
    report_run_id: str | None = None
    section_id: str | None = None
    parent_id: str | None = None
    retry_of: str | None = None
    status: str = "Running"
    ended_at: datetime | None = None
    outcome_code: str | None = None
    failure_code: str | None = None
    receipt_ref: str | None = None

    # A technical attempt is distinct from its activity, parent and any previous attempt.
    def __post_init__(self) -> None:
        """Validate the immutable request shape and the permitted start or end state."""
        _execution_reference(self.execution_id)
        for ref in (self.principal_ref, self.activity_ref):
            _execution_reference(ref, limit=256)
        if self.authorization_ref is not None:
            _execution_reference(self.authorization_ref, limit=256)
        else:
            if any(ref is not None for ref in (self.parent_id, self.retry_of, self.report_run_id, self.section_id)):
                raise ValueError("Linked attempts require an authorization reference.")
            if self.stage == "inventory" and self.mode == "interactive":
                if self.status != "Succeeded" and self.receipt_ref is not None:
                    raise ValueError("Pending or failed inventory cannot have a receipt.")
                for prefix, ref in (("bronze-", self.capture_id), ("readback-", self.receipt_ref)):
                    if ref is None and self.status != "Succeeded":
                        continue
                    if (not isinstance(ref, str) or ref == self.execution_id or not ref.startswith(prefix)
                            or str(UUID(ref[len(prefix):])) != ref[len(prefix):]):
                        raise ValueError("Invalid measured capture or inventory readback.")
            elif self.stage != "discovery":
                raise ValueError("An authorization reference is required for this attempt.")
        for ref in (self.capture_id, self.report_run_id, self.parent_id, self.retry_of):
            if ref is not None:
                _execution_reference(ref)
        if (self.execution_id in (self.activity_ref, self.parent_id, self.retry_of)
                or (self.retry_of is not None and self.parent_id == self.retry_of)
                or self.mode not in ("interactive", "pipeline")
                or self.stage not in ("register", "discovery", "inventory", "prepare", "report", "section")
                or (self.stage == "discovery" and self.capture_id is not None)
                or (self.stage in ("report", "section")) != (self.report_run_id is not None)
                or (self.report_run_id is not None and self.capture_id is None)
                or (self.section_id not in ("F", "I") if self.stage == "section" else self.section_id is not None)):
            raise ValueError("Inconsistent attempt scope.")
        for stamp in (self.started_at, self.ended_at):
            if stamp is not None:
                _timestamp(stamp)
                if stamp.utcoffset().total_seconds() != 0:
                    raise ValueError("Tracking times must be UTC.")
        if self.started_at is None:
            raise ValueError("Missing start time.")
        if self.status == "Running":
            if any(v is not None for v in (self.ended_at, self.outcome_code, self.failure_code, self.receipt_ref)):
                raise ValueError("Unexpected terminal details.")
            return
        if self.receipt_ref is not None:
            _execution_reference(self.receipt_ref, limit=256)
        if (self.ended_at is None or self.ended_at < self.started_at or self.outcome_code not in VALIDATION_OUTCOMES
                or self.status != {"VALIDATED": "Succeeded", "DENIED": "Rejected"}.get(self.outcome_code, "Failed")
                or self.failure_code != (None if self.status == "Succeeded" else self.outcome_code)
                or (self.status == "Succeeded" and (self.receipt_ref is None
                                                   or (self.stage != "discovery" and self.capture_id is None)))):
            raise ValueError("Invalid attempt outcome.")


# Preserve controlled failure reasons without passing raw exceptions to the tracking provider.
def _execution_outcome(outcome) -> str:
    """Classify a known failure or accept an existing controlled outcome code."""
    if type(outcome) is str and outcome in VALIDATION_OUTCOMES:
        return outcome
    if isinstance(outcome, (KeyboardInterrupt, EOFError)):
        return "CANCELLED"
    if isinstance(outcome, PermissionError):
        return "DENIED"
    if isinstance(outcome, (RuntimeError, OSError)):
        return "TECHNICAL_FAILURE"
    raise ValueError("Unknown execution outcome.")


# Technical identity does not grant access, register a case or authorize a retry.
@dataclass(frozen=True, kw_only=True, repr=False)
class _DirectAttempt:
    """One direct activity, bound to the lifetime of its SQL credential."""

    store: "ExecutionDatabase"
    principal_id: str
    workspace_id: str
    activity_id: str
    mode: str
    execution_id: str = field(default_factory=lambda: str(uuid4()), init=False)
    approval_reference: None = field(default=None, init=False)

    # Recheck the bound identity before further listing calls, not only before writing the outcome.
    def require_active(self) -> None:
        """Stop if the direct activity, caller, workspace, mode or credential is no longer current."""
        context = self.store.runtime.context
        self.store.require_token()
        if (self.store._principal() != self.principal_id or context["activityId"] != self.activity_id
                or context["currentWorkspaceId"] != self.workspace_id
                or self.mode != ("pipeline" if context["isForPipeline"] else "interactive")):
            raise PermissionError("Direct execution identity changed.")


# Keep discovery and inventory attempts distinct even within the same interactive session.
class DiscoveryAttempt(_DirectAttempt):
    """A new metadata-only listing, never an inventory writer."""


# The version prefix distinguishes executions that must bind before writing from older unknowns.
@dataclass(frozen=True, kw_only=True, repr=False)
class InventoryAttempt(_DirectAttempt):
    """A fresh supervised interactive Bronze scan, never a recovery or processing attempt."""

    execution_id: str = field(default_factory=lambda: "scan2-" + str(uuid4()), init=False)


# Use the same conditional writer for manual and pipeline attempts. Never retry a lost acknowledgement.
def track_execution(services, attempt: RegistrationAttempt | _DirectAttempt, start: ExecutionRun,
                    *, outcome=None) -> ExecutionRun:
    """Confirm one start or an explicit end and read it back under current authority.

    The trusted writer verifies identity, activity, stage, scope and recovery permission.
    It must enforce insert-once, one linked retry and conditional end atomically.
    A missing acknowledgement requires manual reconciliation, never another automatic call.
    """
    if (type(attempt) not in (RegistrationAttempt, DiscoveryAttempt, InventoryAttempt)
            or type(start) is not ExecutionRun or start.status != "Running"):
        raise ValueError("Expected an authorized attempt and its starting record.")
    if isinstance(attempt, _DirectAttempt):
        stage = "discovery" if type(attempt) is DiscoveryAttempt else "inventory"
        if (start.stage != stage or start.mode != attempt.mode or start.parent_id is not None
                or start.retry_of is not None or start.authorization_ref is not None
                or (outcome is None and start.capture_id is not None)):
            raise PermissionError("Technical attempt scope mismatch.")
    attempt.require_active()
    if ((start.execution_id, start.principal_ref, start.activity_ref, start.authorization_ref) !=
            (attempt.execution_id, attempt.principal_id, attempt.activity_id, attempt.approval_reference)
            or start.started_at > datetime.now(timezone.utc)):
        raise PermissionError("Attempt identity mismatch.")
    code = None if outcome is None else _execution_outcome(outcome)
    try:
        if services.authorize_execution(attempt, start, code) is not True:
            raise PermissionError("Tracking unavailable.")
        if start.report_run_id is not None and services.verify_report(start) is not True:
            raise PermissionError("Report request not confirmed.")
        current = services.read_execution(start.execution_id)
        if code is None:
            if current is not None:
                raise ValueError("Existing attempt requires reconciliation.")
            for link in (start.parent_id, start.retry_of):
                if link is None:
                    continue
                prior = services.read_execution(link)
                if (type(prior) is not ExecutionRun or prior.execution_id != link
                        or prior.started_at >= start.started_at
                        or (prior.capture_id is not None and prior.capture_id != start.capture_id)
                        or prior.report_run_id != start.report_run_id
                        or (prior.section_id is not None and prior.section_id != start.section_id)):
                    raise ValueError("Invalid attempt link.")
                if link == start.retry_of and (
                        prior.status not in ("Rejected", "Failed") or prior.ended_at > start.started_at
                        or prior.stage != start.stage or prior.capture_id != start.capture_id
                        or prior.section_id != start.section_id or prior.authorization_ref == start.authorization_ref):
                    raise ValueError("Invalid recovery attempt.")
            attempt.require_active()
            if services.confirm_start(start) is not True or services.read_execution(start.execution_id) != start:
                raise RuntimeError("Start not confirmed.")
            attempt.require_active()
            return start

        if type(current) is not ExecutionRun:
            raise RuntimeError("Missing confirmed start.")
        if current.status == "Running":
            if current != start:
                raise ValueError("Conflicting start.")
            attempt.require_active()
            if isinstance(attempt, _DirectAttempt):
                _confirm_outcome(services, attempt.execution_id, code)
            else:
                confirm_validation_outcome(services, attempt, code)
            current = services.read_execution(start.execution_id)
        if (type(current) is not ExecutionRun or current.outcome_code != code
                or current.ended_at > datetime.now(timezone.utc)
                or (start.capture_id is not None and current.capture_id != start.capture_id)
                or (start.capture_id is None and current.capture_id is not None and current.receipt_ref is None)
                or replace(current, status="Running", ended_at=None, outcome_code=None, failure_code=None,
                           receipt_ref=None, capture_id=start.capture_id) != start):
            raise RuntimeError("Conflicting or unconfirmed outcome.")
        if current.receipt_ref is not None and services.verify_receipt(current) is not True:
            raise RuntimeError("Receipt not verified.")
        attempt.require_active()
        return current
    except (AttributeError, LookupError, ValueError, TypeError, RuntimeError, OSError, EOFError, KeyboardInterrupt):
        failure = RuntimeError("Tracking not confirmed. Stop and reconcile the original attempt manually.")
    raise failure from None



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 10. Connect the approved tracking writer
# - **Target:** `operations_sql_target` takes the direct workspace ID and reads SQL database metadata using SemPy. It returns the host and catalog as text only after one exact `sqldb_gailur_operations` match. Missing, ambiguous or incomplete metadata stops the run.
# - **Runtime only:** `notebook_discovery_tracker(notebookutils, mode=mode)` uses NotebookUtils to request the SQL resource for the current identity. Requires pyodbc and ODBC Driver 18 for SQL Server. No operator credentials, prompt or fallback.
# - **Inventory only:** Direct interactive inventory can opt in to one extra pre-start SQL access or procedure-signature read per case after an isolated ODBC timeout. Use the same target and token, wait one second and recheck scope. No retry by default, for discovery, or for any stored procedure.
# - **Discovery:** Confirm the transactional database, SQL identity and start/end permissions before a direct `interactive` or `pipeline` run. Stop if the token expires soon or expiry is unreadable. Verify the committed result separately. Previously authorized listings keep their explicit references and receipts.
# - **Other stages:** Bind `SqlExecutionTracker` to the same trusted attempt and exact stage, mode and authorized links. Optional parent, retry, capture, report and section references default to None. Supply a verified receipt reference for success.
# - **Result:** `track_execution` returns a restricted `ExecutionRun` with text references, UTC times and status after independent readback. A failed or rejected finish writes exactly one controlled error with the outcome. Never call a second logger.
# - **Report only:** For an approved report without an execution, `store.log_report_error` requires text report, capture, authorization and event references plus a controlled code. It verifies one error in `ExecutionLog` and returns nothing. It does not change the report.
# - **Stop:** Missing authority, a different identity, timeout or conflicting result blocks work. Do not repeat a write after an uncertain acknowledgement.

# CELL ********************

# Compare the independent readback with the approved text, not with an exception or echoed input.
_ERROR_MESSAGES = {
    "DENIED": "Access denied. Check the assigned permissions before retrying.",
    "TECHNICAL_FAILURE": "The operation failed. Check service availability and reconcile the run.",
    "INVALID_PREFILL": "The prefilled template failed validation. Check the approved template version.",
    "CANCELLED": "The operation was cancelled. Check the last confirmed state before retrying.",
    "GENERATION_FAILED": "Report generation failed. Review the required inputs before retrying.",
    "TRANSFER_FAILED": "Transfer failed. Check the destination and confirm whether delivery occurred.",
}


# ODBC returns datetime2 as a naive datetime; the procedures store UTC exclusively.
def _sql_utc(value: datetime) -> datetime:
    """Restore the UTC offset without changing the stored microseconds."""
    if type(value) is not datetime or value.tzinfo is not None:
        raise ValueError("Unexpected database time.")
    return value.replace(tzinfo=timezone.utc)


# Keep every page on the original Fabric route. Never follow a returned URL or redirect.
def _fabric_metadata(endpoint: str):
    """Yield metadata from a bounded listing or stop if the response is incomplete."""
    from sempy.fabric import FabricRestClient
    from sempy.fabric.exceptions import FabricHTTPException

    client = FabricRestClient()
    seen = set()
    params = {}
    for _ in range(100):
        try:
            response = client.get(endpoint, params=params, timeout=10, allow_redirects=False,
                                  headers={"x-ms-fabric-skill": "spark-cli"})
        except FabricHTTPException:
            raise PermissionError("Fabric metadata unavailable.") from None
        if response.status_code != 200:
            raise RuntimeError("Incomplete Fabric metadata.")
        page = response.json()
        if type(page) is not dict or type(page.get("value")) is not list:
            raise ValueError("Invalid Fabric metadata.")
        for item in page["value"]:
            if type(item) is not dict:
                raise ValueError("Invalid Fabric item.")
            yield item
        token = page.get("continuationToken")
        if token is None and page.get("continuationUri") is None:
            return
        if type(token) is not str or not token.strip() or token in seen:
            raise ValueError("Incomplete Fabric pagination.")
        seen.add(token)
        params = {"continuationToken": token}
    raise RuntimeError("Fabric metadata page limit reached.")


# Select the transactional database from workspace metadata, never from an operator or inferred URL.
def operations_sql_target(workspace_id: str) -> tuple[str, str]:
    """Return the validated host and catalog of the unique operations SQL database."""
    workspace = UUID(workspace_id)
    if not workspace.int or str(workspace) != workspace_id.lower():
        raise ValueError("Invalid workspace identity.")
    name = "sqldb_gailur_operations"
    target = None
    for item in _fabric_metadata(f"/v1/workspaces/{workspace}/sqlDatabases"):
        display = item["displayName"]
        _text(display)
        if display.casefold() != name:
            continue
        if (display != name or target is not None or item["type"] != "SQLDatabase"
                or item["workspaceId"] != str(workspace)):
            raise ValueError("Ambiguous or mismatched operations database.")
        item_id = UUID(item["id"])
        properties = item["properties"]
        database = properties["databaseName"]
        server = properties["serverFqdn"]
        _text(server, database)
        if not item_id.int or str(item_id) != item["id"] or database != f"{name}-{item_id}":
            raise ValueError("Operations catalog mismatch.")
        # ODBC supplies the port. Only a single explicit default port may appear in metadata.
        host = server.removesuffix(",1433")
        if len(host) > 253 or not re.fullmatch(
                r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+database\.fabric\.microsoft\.com", host):
            raise ValueError("Invalid transactional SQL host.")
        target = host, database
    if target is None:
        raise RuntimeError("Operations database unavailable.")
    return target


# The runtime returns a string. Keep its original expiry for rejection only, never as identity evidence.
@dataclass(frozen=True, repr=False)
class _SqlToken:
    """In-memory credential for one operation. Never display or serialize it."""

    token: str
    expires_on: int


# Bound acquisition independently of ODBC. An abandoned worker cannot connect to SQL or list files.
def _notebook_sql_token(utils) -> _SqlToken:
    """Request only the SQL resource and read the token's exp as a conservative timing limit."""
    import base64
    import json
    from concurrent.futures import ThreadPoolExecutor

    worker = ThreadPoolExecutor(max_workers=1)
    try:
        request = worker.submit(utils.credentials.getToken, "https://database.windows.net/")
        if request.exception(timeout=15) is not None:
            raise PermissionError("SQL token unavailable.")
        token = request.result()
    finally:
        worker.shutdown(wait=False, cancel_futures=True)
    if type(token) is not str or not re.fullmatch(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", token):
        raise PermissionError("Invalid SQL credential.")
    payload = token.split(".")[1]
    try:
        claims = json.loads(base64.b64decode(payload + "=" * (-len(payload) % 4), altchars=b"-_", validate=True))
    except (ValueError, RecursionError):
        raise PermissionError("SQL token expiry unavailable.") from None
    if type(claims) is not dict or type(claims.get("exp")) is not int:
        raise PermissionError("SQL token expiry unavailable.")
    return _SqlToken(token, claims["exp"])


class _SqlPreflightTimeout(RuntimeError):
    """A driver timeout before the first result of an opted-in preflight SELECT."""


# Only the structured driver state can qualify. Mixed diagnostics and chained errors fail closed.
def _isolated_sql_timeout(error) -> bool:
    """Never infer a timeout from a message, a generic connection failure or another exception."""
    if (error.__context__ is not None or error.__cause__ is not None or len(error.args) not in (1, 2)
            or type(error.args[0]) is not str or error.args[0] not in ("HYT00", "HYT01")):
        return False
    if len(error.args) == 1:
        return True
    detail = error.args[1]
    return (type(detail) is str and all(code == error.args[0]
            for code in re.findall(r"\[([A-Za-z0-9]{5})\]", detail)))


# Bind the transactional endpoint and a short-lived SQL audience access token outside business inputs.
@dataclass(frozen=True, kw_only=True, repr=False)
class ExecutionDatabase:
    """One approved Fabric SQL database, runtime and Entra AccessToken. No credential fallback."""

    runtime: object
    server: str
    database: str
    access_token: object

    # Reject connection-string options, analytics endpoints and stale identity bindings before connecting.
    def _principal(self) -> str:
        """Return the direct Fabric caller. SQL must independently match its authenticated SID."""
        context = self.runtime.context
        principal = context["userId"]
        if (not re.fullmatch(r"[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*\.database\.fabric\.microsoft\.com", self.server)
                or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", self.database)
                or not re.fullmatch(r"[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}", principal)
                or context["isReferenceRun"] is not False or context.get("parentRunId") or context.get("rootRunId")
                or type(context["isForPipeline"]) is not bool or type(context["isForInteractive"]) is not bool
                or context["isForPipeline"] == context["isForInteractive"]):
            raise PermissionError("Tracking scope unavailable.")
        _ids(context["currentWorkspaceId"], context["activityId"])
        return principal

    # Require enough remaining lifetime for a bounded connection and statement.
    def require_token(self) -> None:
        """Reject missing, stale or invalid SQL credentials before a call or listing."""
        if (type(self.access_token.token) is not str or not self.access_token.token
                or type(self.access_token.expires_on) not in (int, float)
                or not datetime.now(timezone.utc).timestamp() + 30 < self.access_token.expires_on < float("inf")):
            raise PermissionError("Current SQL identity required.")

    # Keep the only eligible read statements fixed. No procedure or caller-supplied SQL may opt in.
    def _preflight_read(self, *, baseline: bool, before_retry) -> tuple | None:
        """Repeat a bounded read once only after checking the inventory caller's scope and budget."""
        statement = (
            "SELECT COUNT(*) FROM sys.parameters WHERE ((name=N'@BaselineCaptureID' "
            "AND object_id IN (OBJECT_ID(N'dbo.usp_StartExecution'),OBJECT_ID(N'dbo.usp_EndExecution'))) "
            "OR (name=N'@PendingCaptureID' AND object_id=OBJECT_ID(N'dbo.usp_StartExecution'))) "
            "AND CONVERT(uniqueidentifier,SUSER_SID())=CONVERT(uniqueidentifier,?)"
        ) if baseline else (
            "SELECT DB_NAME(), CONVERT(int, SERVERPROPERTY('EngineEdition')), "
            "CASE WHEN DATALENGTH(SUSER_SID()) = 16 AND CONVERT(uniqueidentifier, SUSER_SID()) "
            "= CONVERT(uniqueidentifier, ?) THEN 1 ELSE 0 END, "
            "HAS_PERMS_BY_NAME('dbo.usp_StartExecution','OBJECT','EXECUTE'), "
            "HAS_PERMS_BY_NAME('dbo.usp_EndExecution','OBJECT','EXECUTE')")
        parameters = (self._principal(),)
        if before_retry is None:
            return self._call(statement, parameters)
        try:
            return self._call(statement, parameters, classify_timeout=True)
        except _SqlPreflightTimeout:
            if before_retry(self) is not True or self._principal() != parameters[0]:
                raise RuntimeError("Preflight retry unavailable.") from None
        return self._call(statement, parameters)

    # The SQL service authenticates the token; do not trust an unverified identity or audience claim.
    def verify_discovery_access(self, *, before_retry=None) -> None:
        """Require the expected catalog, Fabric SQL engine, direct SID and both procedure permissions."""
        if self._preflight_read(baseline=False, before_retry=before_retry) != (self.database, 12, 1, 1, 1):
            raise PermissionError("SQL discovery access not confirmed.")

    # The discovery-only procedure versions cannot finalize a capture resolved after streaming.
    def verify_baseline_support(self, *, before_retry=None) -> None:
        """Stop before an inventory start or file access if either procedure is out of date."""
        if self._preflight_read(baseline=True, before_retry=before_retry) != (3,):
            raise PermissionError("Inventory SQL binding unavailable.")

    # Bind data as parameters only. A new connection for each read observes committed state.
    def _call(self, statement: str, parameters: tuple, *, classify_timeout=False) -> tuple | None:
        """Use one bounded ODBC call. Never replay an interrupted call or return driver diagnostics."""
        import struct
        from contextlib import closing

        try:
            import pyodbc
        except ImportError:
            raise RuntimeError("SQL driver unavailable.") from None
        self._principal()
        self.require_token()
        token = self.access_token.token.encode("utf-16-le")
        connection = ("DRIVER={ODBC Driver 18 for SQL Server};"
                      f"SERVER=tcp:{self.server},1433;DATABASE={self.database};"
                      "Encrypt=yes;TrustServerCertificate=no;ConnectRetryCount=0;")
        waiting = True
        try:
            # The procedures own their transactions. Do not nest them in an ODBC transaction.
            with closing(pyodbc.connect(connection, autocommit=True, timeout=10,
                                         attrs_before={1256: struct.pack("<I", len(token)) + token})) as db:
                waiting = False
                db.timeout = 15
                with closing(db.cursor()) as cursor:
                    waiting = True
                    cursor.execute(statement, parameters)
                    row = cursor.fetchone()
                    waiting = False
                    if (row is not None and cursor.fetchone() is not None) or cursor.nextset():
                        raise RuntimeError("Ambiguous tracking result.")
                    return None if row is None else tuple(row)
        except pyodbc.Error as error:
            failure = RuntimeError("SQL acknowledgement unavailable. Reconcile manually.")
            if classify_timeout and waiting and _isolated_sql_timeout(error):
                failure = _SqlPreflightTimeout("Preflight read timed out.")
        raise failure from None

    # This path is only for an authorized existing report with no execution; never call it after an end.
    def log_report_error(self, *, report_id: str, capture_id: str, authorization_ref: str,
                         log_id: str, code: str) -> None:
        """Confirm a fixed report-only error by event ID without creating or updating a report."""
        for ref in (report_id, capture_id, log_id):
            _execution_reference(ref)
        _execution_reference(authorization_ref, limit=256)
        if type(code) is not str or code not in _ERROR_MESSAGES:
            raise ValueError("Unknown error code.")
        statement = ("EXEC dbo.usp_LogError @LogID=?, @PrincipalRef=?, @ErrorCode=?, @ReportRunID=?, "
                     "@EvidenceCaptureID=?, @AuthorizationRef=?, @ReadOnly=?")
        try:
            principal = self._principal()
            args = (log_id, principal, code, report_id, capture_id, authorization_ref)
            ack = self._call(statement, args + (False,))
            if (ack is None or len(ack) != 6 or _sql_utc(ack[1]) > datetime.now(timezone.utc)
                    or ack != (log_id, ack[1], None, report_id, code, _ERROR_MESSAGES[code])
                    or self._principal() != principal or self._call(statement, args + (True,)) != ack):
                raise RuntimeError("Unconfirmed report error.")
            return
        except (AttributeError, LookupError, TypeError, ValueError, RuntimeError, OSError, EOFError, KeyboardInterrupt):
            failure = RuntimeError("Report error not confirmed. Reconcile the original event manually.")
        raise failure from None


# Use one writer per authorized attempt. Business notebooks never handle SQL, tokens or error messages.
@dataclass(kw_only=True, repr=False)
class SqlExecutionTracker:
    """Bind one trusted attempt and permitted scope, never an operator-provided grant."""

    store: ExecutionDatabase
    attempt: RegistrationAttempt | _DirectAttempt
    stage: str
    mode: str
    receipt_ref: str | None
    capture_id: str | None = None
    report_run_id: str | None = None
    section_id: str | None = None
    parent_id: str | None = None
    retry_of: str | None = None
    _start: ExecutionRun | None = field(default=None, init=False)
    _end_ack: datetime | None = field(default=None, init=False)
    _pending: str | None = field(default=None, init=False)
    _baseline: str | None = field(default=None, init=False)
    _expected_receipt: str | None = field(default=None, init=False)

    # Require the reservation and the first committed receipt before deciding between append and replay.
    def baseline_state(self, capture_id: str) -> tuple[datetime, str | None]:
        """Return the first successful start and receipt, or this start for an unseen capture."""
        a = self.confirm_attempt(self.store.runtime.context)
        if (self.stage != "inventory" or self.capture_id is not None or self._start is None
                or self._pending is not None or self.read_execution(a.execution_id) != self._start
                or not capture_id.startswith("bronze-") or str(UUID(capture_id[7:])) != capture_id[7:]):
            raise PermissionError("No running inventory reservation.")
        row = self.store._call(
            "EXEC dbo.usp_StartExecution @ExecutionRunID=?, @PrincipalRef=?, @ReadOnly=1, "
            "@AuthorizationRef=?, @ActivityRef=?, @BaselineCaptureID=?",
            (a.execution_id, a.principal_id, a.approval_reference, a.activity_id, capture_id))
        if row == (None, None):
            return self._start.started_at, None
        if row is None or len(row) != 2 or _sql_utc(row[0]) >= self._start.started_at:
            raise RuntimeError("Unresolved inventory history.")
        _execution_reference(row[1])
        return _sql_utc(row[0]), row[1]

    # Commit and independently read the measured capture before the first possible append.
    def bind_baseline(self, capture_id: str, receipt: str) -> ExecutionRun:
        """A missing acknowledgement leaves the reservation unresolved. Never replay this transition."""
        stamp, prior = self.baseline_state(capture_id)
        if (type(self.attempt) is not InventoryAttempt or self._start.capture_id is not None
                or receipt != bronze_reference("readback", capture_id, stamp.isoformat()) or prior is not None):
            raise ValueError("Unexpected baseline receipt.")
        start = self._start
        expected = replace(start, capture_id=capture_id)
        self._pending = "bind"
        ack = self.store._call(
            "EXEC dbo.usp_StartExecution @ExecutionRunID=?, @PrincipalRef=?, @ReadOnly=0, @ActivityRef=?, "
            "@StartedAt=?, @PendingCaptureID=?",
            (start.execution_id, start.principal_ref, start.activity_ref, start.started_at.isoformat(), capture_id))
        if ack != (start.execution_id, capture_id) or self.read_execution(start.execution_id) != expected:
            raise RuntimeError("Unconfirmed pending inventory.")
        self._start = expected
        self._baseline = capture_id
        self._expected_receipt = receipt
        self._pending = None
        return expected

    # Only a prior committed receipt permits a read-only replay without a pending write.
    def finish_baseline(self, capture_id: str, receipt: str) -> ExecutionRun:
        """Recheck the original receipt after both stored projections have been verified."""
        if self._baseline is None:
            stamp, prior = self.baseline_state(capture_id)
            if (type(self.attempt) is not InventoryAttempt or prior is None or receipt != prior
                    or receipt != bronze_reference("readback", capture_id, stamp.isoformat())):
                raise RuntimeError("Read-only replay not confirmed.")
            self._baseline, self._expected_receipt = capture_id, prior
        if self._baseline != capture_id or receipt != self._expected_receipt:
            raise RuntimeError("Inventory receipt changed.")
        self.receipt_ref = receipt
        return track_execution(self, self.attempt, self._start, outcome="VALIDATED")

    # Recheck the executing identity and direct activity, not a saved operator-supplied context.
    def confirm_attempt(self, context) -> RegistrationAttempt | _DirectAttempt:
        """Recheck a direct technical operation or an existing authorization without prompting."""
        a = self.attempt
        if type(a) in (DiscoveryAttempt, InventoryAttempt):
            stage = "discovery" if type(a) is DiscoveryAttempt else "inventory"
            if (self.stage != stage or a.store is not self.store or self.mode != a.mode
                    or (stage == "inventory" and self.mode != "interactive")
                    or (stage == "discovery" and self.receipt_ref is not None)
                    or any(v is not None for v in (self.retry_of, self.parent_id, self.capture_id,
                                                  self.report_run_id, self.section_id))):
                raise PermissionError("Invalid technical attempt scope.")
        elif type(a) is not RegistrationAttempt:
            raise PermissionError("Approved tracking attempt required.")
        a.require_active()
        live = self.store.runtime.context
        if (self.store._principal() != a.principal_id or live["activityId"] != a.activity_id
                or live["currentWorkspaceId"] != a.workspace_id
                or self.mode != ("pipeline" if live["isForPipeline"] else "interactive")
                or any(context[k] != live[k] for k in ("userId", "activityId", "currentWorkspaceId",
                                                       "isForPipeline", "isForInteractive", "isReferenceRun"))):
            raise PermissionError("Tracking identity changed.")
        return a

    # Compare every immutable field against the binding; only the caller's UTC start varies.
    def authorize_execution(self, attempt: RegistrationAttempt | _DirectAttempt, start: ExecutionRun,
                            code: str | None) -> bool:
        """Bind the exact attempt before reads and reject another stage, session or start."""
        a = self.confirm_attempt(self.store.runtime.context)
        expected = ExecutionRun(execution_id=a.execution_id, stage=self.stage, mode=self.mode,
                                principal_ref=a.principal_id, activity_ref=a.activity_id,
                                authorization_ref=a.approval_reference, started_at=start.started_at,
                                capture_id=self._start.capture_id if type(a) is InventoryAttempt and self._start else self.capture_id,
                                report_run_id=self.report_run_id, section_id=self.section_id,
                                parent_id=self.parent_id, retry_of=self.retry_of)
        if (attempt != a or expected != start or self._start not in (None, start)
                or self._pending is not None or (code is not None and self._start is None)):
            raise PermissionError("Attempt scope changed.")
        if code == "VALIDATED" and not (self.stage == "discovery" and self.receipt_ref is None):
            _execution_reference(self.receipt_ref, limit=256)
            if type(a) is InventoryAttempt and (self._baseline is None or self.receipt_ref != self._expected_receipt):
                raise PermissionError("No measured inventory capture.")
        return True

    # Match the trusted report binding; SQL independently checks the request and capture before insert.
    def verify_report(self, start: ExecutionRun) -> bool:
        """Require the approved pair. A report link cannot be inferred from a capture."""
        return (self.report_run_id is not None and self.capture_id is not None
                and (start.report_run_id, start.capture_id, start.section_id)
                == (self.report_run_id, self.capture_id, self.section_id))

    # A technical discovery receipt proves only completion of the authorized operation.
    def verify_receipt(self, current: ExecutionRun) -> bool:
        """Verify the committed discovery pointer or the separately supplied legacy receipt."""
        expected = self.receipt_ref
        if expected is None and self.stage == current.stage == "discovery":
            expected = self.attempt.execution_id
        return (current.execution_id == self.attempt.execution_id and current.status == "Succeeded"
                and (self._baseline is None or current.capture_id == self._baseline)
                and current.receipt_ref is not None and current.receipt_ref == expected)

    # Use explicit read mode, never a blind second start or a broad table SELECT.
    def read_execution(self, execution_id: str) -> ExecutionRun | None:
        """Read one authorized row and its complete expected error state, including timestamp and link."""
        a = self.confirm_attempt(self.store.runtime.context)
        if not execution_id or execution_id not in (a.execution_id, self.parent_id, self.retry_of):
            raise PermissionError("Unbound tracking read.")
        row = self.store._call("EXEC dbo.usp_StartExecution @ExecutionRunID=?, @PrincipalRef=?, @ReadOnly=1",
                               (execution_id, a.principal_id))
        if row is None:
            return None
        if len(row) != 23 or row[0] != execution_id or row[3] != a.principal_id:
            raise RuntimeError("Unconfirmed execution scope.")
        run = ExecutionRun(execution_id=row[0], stage=row[1], mode=row[2], principal_ref=row[3],
                           activity_ref=row[4], authorization_ref=row[5], started_at=_sql_utc(row[6]),
                           capture_id=row[7], report_run_id=row[8], section_id=row[9], parent_id=row[10],
                           retry_of=row[11], status=row[12], ended_at=None if row[13] is None else _sql_utc(row[13]),
                           outcome_code=row[14], failure_code=row[15], receipt_ref=row[16])
        expected = (None,) * 6 if run.failure_code is None else (
            execution_id, row[13], execution_id, None, run.failure_code, _ERROR_MESSAGES[run.failure_code])
        if row[17:] != expected or (execution_id == a.execution_id and self._end_ack is not None
                                    and run.ended_at != self._end_ack):
            raise RuntimeError("Tracking readback mismatch.")
        if self._pending == "start" and run == self._start:
            self._pending = None
        if (self._pending == "finish" and execution_id == a.execution_id
                and self._end_ack is not None and run.ended_at == self._end_ack):
            self._pending = None
        return run

    # Preserve microseconds and the UTC offset; a missing acknowledgement is never a retry signal.
    def confirm_start(self, start: ExecutionRun) -> bool:
        """Insert the approved start once. The shared caller must also read it back."""
        self.authorize_execution(self.attempt, start, None)
        self._pending = "start"
        ack = self.store._call(
            "EXEC dbo.usp_StartExecution @ExecutionRunID=?, @PrincipalRef=?, @ReadOnly=0, @ActivityRef=?, "
            "@AuthorizationRef=?, @Stage=?, @Mode=?, @StartedAt=?, @EvidenceCaptureID=?, @ReportRunID=?, "
            "@SectionID=?, @ParentExecutionRunID=?, @RetryOfExecutionRunID=?",
            (start.execution_id, start.principal_ref, start.activity_ref, start.authorization_ref, start.stage,
             start.mode, start.started_at.isoformat(), start.capture_id, start.report_run_id, start.section_id,
             start.parent_id, start.retry_of))
        if ack != (start.execution_id, "Running"):
            raise RuntimeError("Start not acknowledged.")
        self._start = start
        return True

    # Only the database can couple a failed transition and its error in one transaction.
    def confirm_outcome(self, execution_id: str, code: str) -> bool:
        """Send one controlled finish; never issue a second client-side log call."""
        start = self._start
        if start is None or execution_id != start.execution_id or code not in VALIDATION_OUTCOMES:
            raise PermissionError("Unbound tracking outcome.")
        self.authorize_execution(self.attempt, start, code)
        self._pending = "finish"
        sql = ("EXEC dbo.usp_EndExecution @ExecutionRunID=?, @PrincipalRef=?, @ActivityRef=?, "
               "@AuthorizationRef=?, @StartedAt=?, @OutcomeCode=?, @ReceiptRef=?")
        args = (execution_id, start.principal_ref, start.activity_ref, start.authorization_ref,
                start.started_at.isoformat(), code, self.receipt_ref if code == "VALIDATED" else None)
        if self._baseline is not None and code == "VALIDATED":
            if self.stage != "inventory" or start.capture_id not in (None, self._baseline):
                raise PermissionError("Unexpected inventory capture.")
            sql += ", @BaselineCaptureID=?"
            args += (self._baseline,)
        ack = self.store._call(sql, args)
        status = {"VALIDATED": "Succeeded", "DENIED": "Rejected"}.get(code, "Failed")
        if ack is None or len(ack) != 3 or ack[:2] != (execution_id, status):
            raise RuntimeError("Finish not acknowledged.")
        self._end_ack = _sql_utc(ack[2])
        return True


# Acquire a single credential after resolving the target and validating the original direct activity.
def notebook_execution_store(utils, *, mode: str, inventory_retry=None) -> ExecutionDatabase:
    """Check the driver, metadata, identity and permissions before creating a technical attempt."""
    import pyodbc

    runtime = utils.runtime
    keys = ("currentWorkspaceId", "userId", "activityId", "defaultLakehouseId", "defaultLakehouseName",
            "defaultLakehouseWorkspaceId", "isForPipeline", "isForInteractive", "isReferenceRun")
    binding = tuple(runtime.context[k] for k in keys)
    try:
        if "ODBC Driver 18 for SQL Server" not in pyodbc.drivers():
            raise RuntimeError("Required SQL driver unavailable.")
    except pyodbc.Error:
        raise RuntimeError("SQL driver check failed.") from None
    server, database = operations_sql_target(binding[0])
    store = ExecutionDatabase(runtime=runtime, server=server, database=database, access_token=None)

    # Recheck the same context around each boundary that can block or release the driver.
    def check_binding():
        """Reject a changed principal, activity, mode, workspace or lakehouse."""
        context = runtime.context
        if (tuple(context[k] for k in keys) != binding or store._principal() != context["userId"]
                or mode != ("pipeline" if context["isForPipeline"] else "interactive")):
            raise PermissionError("Discovery activity changed.")

    check_binding()
    store = replace(store, access_token=_notebook_sql_token(utils))
    check_binding()
    if inventory_retry is None:
        store.verify_discovery_access()
    else:
        if mode != "interactive":
            raise PermissionError("Interactive inventory required.")
        store.verify_discovery_access(before_retry=inventory_retry)
    check_binding()
    return store


# A fresh technical listing cannot be promoted to inventory authority.
def notebook_discovery_tracker(utils, *, mode: str) -> SqlExecutionTracker:
    """Bind discovery to the same checked connection path as the restricted writer."""
    return discovery_tracker(notebook_execution_store(utils, mode=mode), mode=mode)


# Retain explicit approved bindings for other callers without requiring them for new discovery.
def discovery_tracker(store: ExecutionDatabase, attempt: RegistrationAttempt | None = None, *, mode: str,
                      receipt_ref: str | None = None) -> SqlExecutionTracker:
    """Create one fresh technical listing or retain a pre-authorized discovery binding."""
    if attempt is None:
        if receipt_ref is not None:
            raise ValueError("Automatic discovery does not accept a receipt.")
        context = store.runtime.context
        attempt = DiscoveryAttempt(store=store, mode=mode, principal_id=store._principal(),
                                   workspace_id=context["currentWorkspaceId"], activity_id=context["activityId"])
    elif receipt_ref is not None:
        _execution_reference(receipt_ref, limit=256)
    tracker = SqlExecutionTracker(store=store, attempt=attempt, stage="discovery", mode=mode, receipt_ref=receipt_ref)
    tracker.confirm_attempt(store.runtime.context)
    return tracker



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 11. Bronze inventory records
# - **Inputs:** Use the authorized case, exact relative paths and measured Bronze versions. Each path is a distinct filing.
# - **Files:** Version `1` inventory records require a SHA-256 hash and byte count. The extraction contracts still require original file bytes.
# - **Embedded Outlook messages:** Only `embedded_message` records in format `msg` and version `2` carry null hash and size together. Identify storage by its parent slot chain and the outer document version. It is not a standalone file.
# - **Scope:** Use the direct interactive identity and existing storage permissions. Eligibility, discovery and technical receipts never grant access.
# - **Readback:** Compare every typed inventory row and attachment edge by key. Stop on missing, extra or changed rows.
# - **Limits:** A Bronze baseline is not source reconciliation. An empty edge projection does not prove there are no attachments.

# CELL ********************

# Use length-delimited UTF-8 fields, not ambiguous path concatenation, timestamps or run IDs.
def bronze_reference(kind: str, *values: str) -> str:
    """Derive a domain-specific opaque reference, not a transfer hash or an approval."""
    digest = sha256()
    for value in (kind, *values):
        data = value.encode("utf-8")
        digest.update(len(data).to_bytes(8, "big"))
        digest.update(data)
    return kind + "-" + str(UUID(bytes=digest.digest()[:16]))


# One row per filing, even when the same content appears at multiple paths.
@dataclass(frozen=True, kw_only=True)
class DocumentInventory:
    CaseID: str
    EvidenceCaptureID: str
    OccurrenceID: str
    DocumentID: str
    DocumentVersionID: str
    OriginalRelativePath: str
    OriginalFileName: str | None
    SourceRole: str
    DocumentStatus: str
    ContentHash: str | None
    SizeBytes: int | None
    FileFormat: str
    ExpectedReader: str
    RecordCategory: str
    ArtifactType: str
    Classification: str
    Sensitivity: str
    AccessScope: str
    Provenance: str
    IntakeReference: str
    CapturedAt: datetime
    CutoffAt: datetime
    SourceModifiedAt: datetime | None
    DocumentDate: date | None
    EffectiveDate: date | None
    ContractVersion: str


# Both endpoints reference DocumentInventory inside the same case and capture.
@dataclass(frozen=True, kw_only=True)
class AttachmentHierarchy:
    CaseID: str
    EvidenceCaptureID: str
    ChildOccurrenceID: str
    ParentOccurrenceID: str
    AttachmentID: str
    RootOccurrenceID: str
    Depth: int


# Physical nullability is not permission to omit the measurements of a file.
def validate_inventory_document(row: DocumentInventory) -> None:
    """Accept the null pair only for non-file Outlook storage; byte-backed records remain unchanged."""
    if row.ArtifactType == "embedded_message":
        if (row.ContractVersion != "2" or row.FileFormat != "msg" or row.ContentHash is not None
                or row.SizeBytes is not None or row.SourceRole != "original" or row.SourceModifiedAt is not None
                or row.DocumentID != bronze_reference("document", row.OccurrenceID)):
            raise ValueError("Invalid embedded message record.")
    else:
        if row.ContractVersion != "1" or type(row.SizeBytes) is not int or not 0 <= row.SizeBytes < 2**63:
            raise ValueError("Invalid file measurements.")
        _hash(row.ContentHash)


# A storage belongs to the exact outer version, never to an exported or reconstructed message.
def verify_storage_links(documents, edges) -> None:
    """Require scoped, consecutive native edges from every storage to a byte-backed root."""
    for key, row in documents.items():
        if row.ArtifactType != "embedded_message":
            continue
        edge = edges.get(key)
        if edge is None:
            raise ValueError("Missing embedded message edge.")
        root = documents.get(edge.RootOccurrenceID)
        parent = documents.get(edge.ParentOccurrenceID)
        if (not root or not parent or root.ArtifactType != "file" or root.OccurrenceID in edges
                or root.OccurrenceID != bronze_reference("filing", root.CaseID, root.OriginalRelativePath)
                or parent.FileFormat != "msg" or type(edge.AttachmentID) is not str
                or not re.fullmatch(r"msg:[0-9A-F]{8}", edge.AttachmentID)
                or type(edge.Depth) is not int or not 1 <= edge.Depth <= 4
                or root.DocumentID != bronze_reference("document", root.CaseID, root.OriginalRelativePath)
                or root.DocumentVersionID != bronze_reference("version", root.DocumentID, root.ContentHash)
                or row.DocumentVersionID != bronze_reference("storage-version", row.DocumentID, root.DocumentVersionID)):
            raise ValueError("Invalid embedded message version or slot.")
        current = row
        for depth in range(edge.Depth, 0, -1):
            link = edges.get(current.OccurrenceID)
            if (not link or link.Depth != depth or link.RootOccurrenceID != root.OccurrenceID
                    or link.ChildOccurrenceID != current.OccurrenceID
                    or link.ParentOccurrenceID not in documents
                    or current.OccurrenceID != bronze_reference("part", link.ParentOccurrenceID, link.AttachmentID)
                    or current.OriginalRelativePath != root.OriginalRelativePath
                    or (current.CaseID, current.EvidenceCaptureID) != (root.CaseID, root.EvidenceCaptureID)
                    or (link.CaseID, link.EvidenceCaptureID) != (root.CaseID, root.EvidenceCaptureID)):
                raise ValueError("Invalid embedded message lineage.")
            current = documents[link.ParentOccurrenceID]
        if current != root:
            raise ValueError("Invalid embedded message root.")
    for edge in edges.values():
        parent = documents.get(edge.ParentOccurrenceID)
        if not parent or parent.ArtifactType != "embedded_message":
            continue
        child = documents.get(edge.ChildOccurrenceID)
        outer = edges[parent.OccurrenceID]
        if (not child or type(edge.AttachmentID) is not str or not re.fullmatch(r"msg:[0-9A-F]{8}", edge.AttachmentID)
                or child.ArtifactType not in ("attachment", "embedded_message")
                or child.OccurrenceID != bronze_reference("part", parent.OccurrenceID, edge.AttachmentID)
                or child.OriginalRelativePath != parent.OriginalRelativePath
                or (child.CaseID, child.EvidenceCaptureID) != (parent.CaseID, parent.EvidenceCaptureID)
                or (edge.CaseID, edge.EvidenceCaptureID) != (parent.CaseID, parent.EvidenceCaptureID)
                or edge.RootOccurrenceID != outer.RootOccurrenceID or edge.Depth != outer.Depth + 1 or edge.Depth > 4):
            raise ValueError("Invalid child of embedded message.")


# Compare every stored value by key. Order is immaterial, but duplicate rows never match.
def verify_inventory_pair(expected_documents, expected_edges, documents, attachments) -> None:
    """Verify two independent typed reads, without implying any source or attachment coverage."""
    for received, expected, kind, key in (
        (documents, expected_documents, DocumentInventory, "OccurrenceID"),
        (attachments, expected_edges, AttachmentHierarchy, "ChildOccurrenceID"),
    ):
        if type(received) is not tuple or len(received) != len(expected):
            raise ValueError("Incomplete Bronze readback.")
        remaining = {getattr(row, key): row for row in expected}
        for row in received:
            if type(row) is not kind or row != remaining.pop(getattr(row, key), None):
                raise ValueError("Duplicate, changed or unexpected Bronze row.")
            if kind is DocumentInventory:
                validate_inventory_document(row)
            elif type(row.Depth) is not int or row.Depth < 1:
                raise ValueError("Invalid Bronze numeric type.")
        if remaining:
            raise ValueError("Missing Bronze rows.")
    verify_storage_links({row.OccurrenceID: row for row in documents},
                         {row.ChildOccurrenceID: row for row in attachments})


# Call explicitly after loading the shared notebook; a reference run must not emit output.
def shared_readiness() -> str:
    """Describe local definition readiness without invoking any host service."""
    required = ("Capture", "Occurrence", "AccessScope", "ProcessingApproval", "PolicyReview", "PolicyAssessment", "PolicyVersion",
                "require_authorized", "require_policies", "eligible", "select_rule_references",
                "RegistrationAttempt", "RegistrationReceipt", "RegistrationInventory", "RegistrationServices",
                "ManifestMetadata", "FileFacts", "manifest_index", "eligible_manifest", "file_issue", "original_filename",
                "occurrence_chains", "scoped_receipt", "require_scoped_inventory", "allowed_cases",
                "search_refinement_limit", "folder_status",
                "trusted_registration_request", "confirm_validation_outcome", "ExecutionRun", "track_execution",
                "ExecutionDatabase", "SqlExecutionTracker", "DiscoveryAttempt", "InventoryAttempt", "discovery_tracker",
                "operations_sql_target", "_fabric_metadata", "notebook_discovery_tracker")
    if (globals().get("CONTRACT_VERSION") != "1" or not globals().get("RUNTIME_LIBRARY")
            or not all(callable(globals().get(name)) for name in required)):
        raise RuntimeError("Shared validation definitions are incomplete.")
    return "Shared validation definitions loaded. No case, access or live configuration was checked."

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
