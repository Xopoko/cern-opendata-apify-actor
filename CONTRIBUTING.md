# Contributing

Thanks for your interest in improving this actor. Contributions are welcome.

## Getting started
- Install dependencies: `pip install -r requirements.txt`
- Run locally: `apify run` or `python -m src`

## Development guidelines
- Keep changes focused and well-scoped.
- Update `.actor/input_schema.json` for new input fields.
- Update `.actor/dataset_schema.json` or `.actor/output_schema.json` when
  output shape changes.
- Prefer clear, typed Python and small helper functions.

## Reporting issues
Please include:
- A short description of the problem and expected behavior
- Steps to reproduce
- Relevant logs or stack traces
- Your environment (OS, Python version, Apify CLI version)

## Pull requests
- Summarize the change and why it is needed
- Link any related issues
- Note any behavioral changes or migration steps
