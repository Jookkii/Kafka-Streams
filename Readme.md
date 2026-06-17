## 🚀 Key Features & Architecture

* **Academic Context:** Developed as a core project for the "Big Data Stream Processing" course.
* **Multi-Level Complex Event Processing (CEP):** Hierarchical stream processing pipeline capable of handling structural data enrichment and generating multiple alert types (e.g., instant and windowed metrics).
* **HyperLogLog (HLL) Cardinality Estimation:** Integrated HLL data structures for memory-efficient, complex value aggregation directly at the data sink.
* **Production-Ready Sink Connector:** End-to-end integration with a decoupled database sink via Kafka Connect (currently fully functional, undergoing final refactoring).
