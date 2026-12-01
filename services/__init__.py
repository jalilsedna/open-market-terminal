"""services — thin domain logic per view.

Each view (SPEC.md §4) gets one service module that composes data from
`dataservices/` into the shape its router returns. Services never import a provider
adapter; they call `dataservices/` functions.
"""
