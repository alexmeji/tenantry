# Diagrams

The README's diagrams, as Mermaid sources (`.mmd`) and the SVGs rendered from them. The README
shows the SVGs because crates.io doesn't render Mermaid.

After changing a source, render it again with
[mermaid-cli](https://github.com/mermaid-js/mermaid-cli):

```shell
cd docs/diagrams
for f in *.mmd; do
  npx -p @mermaid-js/mermaid-cli mmdc -i "$f" -o "${f%.mmd}.svg" -b white -c mermaid.json
done
```
