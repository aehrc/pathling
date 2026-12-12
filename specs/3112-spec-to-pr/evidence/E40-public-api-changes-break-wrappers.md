# E40: Changes to the public API in `library-api` tend to break the Python and R wrappers

- **Claim:** In the owner's experience, a change to the public API of the `library-api` module is likely to cause a problem in the Python and R libraries that wrap it.
- **Status:** reported (owner, 2026-12-08)
- **Source:** the owner, in the design discussion
- **How to check:** the failure record a solution keeps (AC1) should show Python or R failures on slices that change `library-api`; past CI history cannot, because those slices passed a full local build first (E35).
- **Does not show:** how often, or which parts of the API are most at risk.
