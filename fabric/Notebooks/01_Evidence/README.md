# Evidence preparation

## Bronze inventory

`nb_gailur_bronze_inventory` inventories authorized files under the selected case's `Original_Documents` folder. It does not extract report text, verify the original transfer or approve evidence for downstream use.

### Before the first write

1. Confirm the restricted NonProd workspace, the same-workspace `dlh_gailur_bronze` default, and the existing `dbo.documentinventory` and `dbo.attachmenthierarchy` Delta schemas. If either table already contains data without a capture index, stop for a reviewed backfill. Do not mix old and new writers.
2. After separate approval, provision [InventoryCaptureMembership](../../../deployment/bronze/InventoryCaptureMembership.sql) with Spark SQL, not the SQL analytics endpoint. If already present, verify its schema instead. Confirm the managed location `Tables/dbo/inventorycapturemembership`. Git sync does not run this script.
3. Use a fresh, authorized interactive session with a single writer, stable originals, SQL execution tracking, and scoped read and append access. The allowlist limits selection; it does not grant access.

### Run all

| Text `CaseID` | Interactive | Pipeline |
| --- | --- | --- |
| `""` | Readiness only, no data access | Rejected |
| Quoted numeric ID, preserving leading zeros | Inventory one eligible case | Metadata discovery only |
| `"ALL"` | Inventory the active `AllowedCaseIDs` sequentially | Rejected |

Restore the blank parameter after use. Do not commit case values or outputs. Review the final counts and attachment gaps even on success. A confirmed local failure before writing can be reported while later cases continue. Correct it and rerun by exact ID, not by list position. On an uncertain write or missing acknowledgement, stop and reconcile the original SQL attempt and all three Delta tables before retrying.

### Attachment coverage

The notebook uses Python's built-in readers for nested MIME messages and internal DOCX/XLSX relationships. It never opens external references or runs macros. It does not require an AI service. For additional formats, validate these pinned libraries and their dependencies in an approved Fabric Environment attached to the notebook. The notebook installs nothing.

| Reader | What it inventories | What still needs review |
| --- | --- | --- |
| `olefile==0.47` | Unicode Outlook `IPM.Note` files with by-value attachments, including standalone nested MSG files, and supported Office Package and Ole10Native payloads | Embedded Outlook storage has no standalone file bytes. It and its descendants remain flagged rather than receiving invented hashes or incorrect parent links. Other message classes and unsupported binary structures also require review. |
| `pypdf==6.10.2` | Reachable PDF file specifications with classic cross-references and raw or single Flate streams. Multiple links to one specification count once. | Encrypted files, compressed cross-references and unsupported stream filters remain flagged. This does not extract page text. |

Use Python 3.11 or later. The optional readers run as child processes with a shared ten-second deadline per original. Check the actual runtime with synthetic fixtures before using live files. Missing or incompatible readers, parser errors, timeouts and resource limits leave explicit gaps. Inspection limits are 8 MiB per original, 4 MiB per part, 16 MiB of decoded parts per original, four levels and 128 parts. Larger originals still receive a checksum.

`AttachmentGapReasons` counts affected occurrences per reason. `AttachmentReview` groups them by next action. Categories can overlap; neither count measures missing files. Keep empty, temporary, unknown and linked items for review. A saved inventory does not establish complete attachment coverage.

When readers improve, newly discovered parts or changed gaps can create a new capture even if all original files are unchanged. With the same readers and observations, the next replay adds no rows. If a known child disappears or changes while its parent's bytes are identical, the case fails before writing. Check the runtime, reader versions and limits before retrying that case.

### Reading a capture

An unchanged rerun adds no Delta rows. Each changed capture has one `header` row in the index, even for an empty case. `PreviousCaptureID` links it to its predecessor. Unchanged documents and links reuse earlier physical rows; filtering the two version tables by the latest capture ID alone is incorrect.

For an authorized case and confirmed capture, exclude the header and join each member on `CaseID` and `OccurrenceID` to `DocumentInventory`, using `DocumentCaptureID` as the document's `EvidenceCaptureID`. For a child, join `EdgeCaptureID` to `AttachmentHierarchy.EvidenceCaptureID` with the same `CaseID` and `ChildOccurrenceID = OccurrenceID`. Require exactly one match per pointer. Preserve `CoverageGaps`: missing links do not prove that a container has no attachments. Only consume a verified, reconciled capture with the required owner sign-off.
