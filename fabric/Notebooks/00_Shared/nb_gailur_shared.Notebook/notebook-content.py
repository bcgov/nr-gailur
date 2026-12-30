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
# **GAILUR-032 / 033 | Shared validation and stage settings | Offline integration draft**
# **Purpose:** Give evidence and reporting notebooks the same validation rules and Python types.
# **Setup and use:** Python 3.11+ standard library, no wheel. Interactive and pipeline callers load `%run nb_gailur_shared` once before creating records. This is a reference, not a pipeline entry point. No operator parameters or live provider are bundled.
# **Inputs:** The trusted host supplies a `Capture` (text IDs and offset-aware times), scoped `Occurrence` records and current `AccessScope` grants. Registration needs `RegistrationAttempt` and `RegistrationServices`. Preparation and report checks require current `ProcessingApproval`, not a preselected policy list. Rule selection takes compatible pairs, Silver history and a selection instant; `retry=None` means a new selection.
# **Policy checks:** `PolicyVersion` identifies a reusable edition. `PolicyAssessment` records a candidate's disposition and rationale. `require_policies` checks a requirement-specific `PolicyReview` against independently verified facts and all authorized editions. Stop on missing, uncertain or superseded support. For a retry supply the original review. This notebook does not search, index, choose authority or verify final claims.
# **Settings:** Operational checks read only the required `vl_gailur_runtime_settings` properties. `AllowedCaseIDs` is semicolon-separated text; `MaxSearchRefinements` is an integer from 0 to 2, subject to a lower approved cap. Citation and transfer helpers require approved folder URL strings. `SharePointOutputFolderUrl` is optional until transfer. No operational defaults.
# **Outputs and effects:** Loading defines Python types and functions only. Calls return in-memory values such as a `frozenset[str]` of eligible IDs, a registration request or a tuple of `RuleReference` records. Registration helpers call host services for metadata and outcome acknowledgement. No direct file or SQL writes, notebook exit or permission grants.
# **No-case review:** In a fresh, unbound interactive session select caller sections 1–6 once, including the silent reference, then choose 7 for readiness without settings or skip 7 and choose 7A for a bounded check of all four settings. Stop there. Neither prompts or starts a case. Folder status checks syntax only, never approval. Offline checks do not prove Fabric connectivity.
# **Stop and retry:** Invalid eligibility yields an empty set or `False`. Stop on missing definitions, invalid records, mismatched authority or unconfirmed tracking. Use a fresh session and authorized attempt for unchanged evidence. Reuse the exact prior selection for a rule retry. Changed evidence needs a new capture. Reloading replaces class identities.
# **Maintenance:** Edit `Deployment/intake_contracts.py` for code or `Deployment/build_shared_notebook.py` for headings. Regenerate with `python -B -m Deployment.build_shared_notebook`. Do not edit generated cells.


# MARKDOWN ********************

# ## 1. Common checks
# Check identifiers, literal paths, timestamps and original byte hashes.

# CELL ********************

# nb_gailur_shared | Load once per caller session, before creating any contract objects.
# Loading is silent. Only explicit registration calls use the caller's trusted services.
"""Shared intake, settings and registration checks. No direct storage access or permission grants."""

import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from hashlib import sha256
from itertools import chain
from typing import Iterable, Literal, Protocol
from urllib.parse import unquote, urlsplit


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
# Validate only the setting needed by the consuming stage. No defaults.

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
    """Return the configured integer only when it meets both the approved and MVP limits."""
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
# Keep the exact outer path and each part's own optional filename. Follow parent and native part IDs, not names.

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
# Identify exact source units for later citation checks.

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
# 030 verifies the capture, scope, dates, inventory, disclosure and audit independently of policy choice. Discover candidates across the authorized library so a shortlist cannot hide a provision. Compare PolicyReview to the independent assessment and original snapshot only after discovery. A selected provision is not a citation or evidence of a case action.

# CELL ********************

# A case may enter preparation without predicting which provisions discovery will find.
@dataclass(frozen=True, kw_only=True)
class ProcessingApproval(_Contract):
    """Restricted 030 evidence, supplied independently of policy discovery and operator input."""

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
# Resolve exact versions, hashes, section keys and selection time.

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
# Require an exact current grant. These checks never grant access.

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
# Require source and observed ManifestMetadata for the same capture, execution and authorization. Compare complete filing, folder, reader and checksum facts by key, not count. Verify template grants separately. Require acknowledgement of the restricted attempt before reporting interactive success.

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


# Shared 072 boundary: accept only controlled codes, not exception text, input values or paths.
def confirm_validation_outcome(services: RegistrationServices, attempt: RegistrationAttempt, code: str) -> None:
    """Submit a controlled status for the existing attempt; stop if tracking is unconfirmed."""
    if type(code) is not str or code not in VALIDATION_OUTCOMES:
        raise ValueError("Unknown validation outcome.")
    if type(attempt) is not RegistrationAttempt or attempt.tracking_ready is not True:
        raise PermissionError("Tracking unavailable.")
    _approval_reference(attempt.execution_id)
    if services.confirm_outcome(attempt.execution_id, code) is not True:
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
        """Return one independent read for comparison by the common 061 validator."""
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


# Call explicitly after loading the shared notebook; a reference run must not emit output.
def shared_readiness() -> str:
    """Describe local definition readiness without invoking any host service."""
    required = ("Capture", "Occurrence", "AccessScope", "ProcessingApproval", "PolicyReview", "PolicyAssessment", "PolicyVersion",
                "require_authorized", "require_policies", "eligible", "select_rule_references",
                "RegistrationAttempt", "RegistrationReceipt", "RegistrationInventory", "RegistrationServices",
                "ManifestMetadata", "FileFacts", "manifest_index", "eligible_manifest", "file_issue", "original_filename",
                "occurrence_chains", "scoped_receipt", "require_scoped_inventory", "allowed_cases",
                "search_refinement_limit", "folder_status",
                "trusted_registration_request", "confirm_validation_outcome")
    if (globals().get("CONTRACT_VERSION") != "1" or not globals().get("RUNTIME_LIBRARY")
            or not all(callable(globals().get(name)) for name in required)):
        raise RuntimeError("Shared validation definitions are incomplete.")
    return "Shared validation definitions loaded. No case, access or live configuration was checked."

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
