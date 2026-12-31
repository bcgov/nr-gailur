# GAILUR: Land Use Report drafting MVP

By the end of the project, GAILUR aims to generate a draft of every section of a Land Use Report for officer review. The first phase focuses on **Status** and **First Nation consultation**.

This repository contains three lakehouse definitions, the operations SQL project, validation and inventory notebooks, and a runtime Variable Library. It contains no case documents.

**Bronze inventory:** Interactive **Run all** with a nonblank `CaseID` now reads files and writes inventory. Review the [setup and run instructions](fabric/Notebooks/01_Evidence/README.md) first. The [capture index Spark SQL](deployment/bronze/InventoryCaptureMembership.sql) is a separate setup step, not a Fabric Git deployment or an operations database migration.

## Proposed workflow

1. The Evidence Preparation Pipeline would organize approved case documents in Microsoft Fabric and link relevant passages to their sources.
2. A drafting step would use those passages to draft each section in scope, starting with Status and First Nation consultation. It would preserve prefilled content and formatting in an editable copy of the report and flag gaps or conflicting evidence for review.
3. An officer would check the draft against the source documents, correct it and decide what to retain. The proposed workflow would not make land-use decisions, determine whether consultation is adequate, sign reports or file official records.

## Explore the proposed Fabric layout

- [Configuration](fabric/Configuration/README.md) and [data storage](fabric/Data_Store/README.md)
- [Shared notebook helpers](fabric/Notebooks/00_Shared/README.md) and [evidence preparation](fabric/Notebooks/01_Evidence/README.md)
- [Knowledge retrieval](fabric/Notebooks/02_Knowledge/README.md) and [ontologies](fabric/Ontologies/README.md)
- [Report drafting](fabric/Notebooks/03_Reporting/README.md) and [evaluation](fabric/Notebooks/04_Evaluation/README.md)
- [Pipelines](fabric/Pipelines/README.md) and [Fabric usage notice](fabric/Readme.md)

### Disclaimer — MVP and Non-Production Use Only

This repository contains materials developed in collaboration with Microsoft as part of a Minimum Viable Product (MVP) initiative. It is intended solely for development, demonstration, testing, and evaluation purposes.

**This MVP is not a production-ready product and must not be used in a production environment in its current form.**

The code, configurations, architecture, and associated materials are provided **“AS IS”**, without warranties of any kind, express or implied, including warranties of accuracy, reliability, security, fitness for a particular purpose, or regulatory compliance.

Any AI-generated content must be independently reviewed and validated by qualified personnel. The solution is not intended to replace professional judgment, authorize land-use decisions, or serve as an authoritative source of government records.

Production adoption requires additional engineering, security and privacy assessments, performance and scalability testing, operational readiness reviews, and formal approval by the responsible organization.

Nothing in this repository constitutes a Microsoft product offering, endorsement, support obligation, service-level agreement, or commitment to future development, maintenance, or production deployment.
