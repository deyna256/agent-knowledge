# Security policy

Report a vulnerability privately to the maintainer at [literallybugcreator@gmail.com](mailto:literallybugcreator@gmail.com). Include the affected version and a minimal reproduction using synthetic data.

Run the HTTP and MCP service behind a trusted application. That application authenticates users, selects material IDs and supplies the scope header. Management endpoints are intended for the trusted application. The status lookup by hash can reveal whether a known document has been indexed anywhere in the catalog. Keep the service on a private network and apply access checks before forwarding browser requests.

Treat source text, extracted facts, citations and index files as private data. Graph extraction sends selected text to the configured model provider. Give the service read-only access to the source directory and restrict remote sources to the configured origin. Pass credentials at runtime.

Only the coordinator should be able to call the private index APIs. Restrict network access and use HTTPS for bearer tokens across hosts. Give the graph service its own database and model credentials, and configure the chunk service with access only to its own index and weights.
