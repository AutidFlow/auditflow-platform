# AuditFlow architecture graph

Open [the interactive guide](auditflow.html) locally. The first nine stops
follow a single event. Stop ten covers [the stress test](../docker/stress/README.md).
Stop eleven follows backpressure from Kafka lag through the partition queue
to a client retry, then shows why a smaller batch needs new evidence.
Stop twelve covers what a report can prove and [the recovery drills](RECOVERY.md).
[The graph](../.ua/knowledge-graph.json) contains 179 selected files, 359
directed relationships and ten layers. A `publishes` edge between two
Java files represents a Kafka handoff. A database edge points to the
migration that defines the relevant storage.

The snapshot follows the [Understand Anything 2.10.8 skill](https://github.com/KnowifyLab/Understand-Anything/blob/865ea118445ac0455f96ad2b2af037663e428c1b/understand-anything-plugin/skills/understand/SKILL.md).
It combines imports, local references and manually traced service boundaries.
Complexity estimates use file length. The fields `project.gitCommitHash` and
`project.analyzedAt` identify the base commit and analysis time. The graph
includes worktree edits. It has no full-project coverage report, incremental
baseline or plugin publication receipts.

## Refresh the map

1. Check the changed source against the [code tour](CODE-TOUR.md). For
   each selected file, add or update its relative path, summary, tags and
   layer membership. Keep IDs in the form `file:<path>`, `config:<path>`
   or `table:<path>`. Update references in edges and tour steps on rename.
2. Trace changes across HTTP routes, Kafka topics and SQL migrations.
   Check every file path against the working tree, update the project
   metadata and review the JSON for private data before embedding it.
3. Validate the graph and rebuild the guide. To produce a full index
   separately, run `/understand --full --no-auto-update` in a clean,
   sanitized copy using a local analysis environment. Review coverage
   and port useful changes into this focused map. Keep customer data,
   credentials and local configuration out of the analysis copy.

## Validate the JSON

Use the pinned [core source](https://github.com/KnowifyLab/Understand-Anything/tree/865ea118445ac0455f96ad2b2af037663e428c1b/understand-anything-plugin/packages/core/src)
files `schema.ts` and `analysis-report.ts`. In a fresh Node 22.24 Docker
container, install `zod@4.3.6` in `/tmp` with `npm install --no-save --ignore-scripts --no-audit --no-fund`.
Disconnect the container from its network before copying in the two source
files and `.ua/knowledge-graph.json` with `docker cp`. Run this check in
`/tmp` using `node --input-type=module` on standard input. It checks the
upstream schema, rejects automatic repairs and verifies one layer per file.

```js
import { readFileSync, writeFileSync } from 'node:fs';
import { stripTypeScriptTypes } from 'node:module';
import assert from 'node:assert/strict';
for (const name of ['analysis-report', 'schema']) {
  writeFileSync(name + '.js', stripTypeScriptTypes(readFileSync(name + '.ts', 'utf8')));
}
const { KnowledgeGraphSchema, validateGraph } = await import('./schema.js');
const g = JSON.parse(readFileSync('knowledge-graph.json', 'utf8'));
assert.deepEqual(KnowledgeGraphSchema.parse(g), g);
const result = validateGraph(g);
assert.deepEqual(result.issues, []);
assert.deepEqual(result.data, g);
const ids = g.nodes.map(n => n.id);
assert.equal(new Set(ids).size, ids.length);
assert.deepEqual(g.layers.flatMap(l => l.nodeIds).sort(), ids.sort());
console.log(g.nodes.length, 'nodes,', g.edges.length, 'edges');
```

## Build a team walkthrough

Open [auditflow.html](auditflow.html) from a local checkout. In **Code map**
select a tour stop or look up a file. Add the stop or individual files to
**My guide**. Follow a connection to include a related file. In **Build a
guide**, reorder the list and add notes. Download the Markdown before closing
the tab. Save it under `docs/` to keep its source links working. The page
stores the draft in memory and makes no API calls. Check your notes for
sensitive data before sharing them.

## Rebuild the offline guide

The workload selector uses [aggregate samples](stress-samples.json) from
local Docker runs. Each sample holds elapsed seconds, unique events
acknowledged and rows stored. Run metadata includes the peak sampled Kafka
lag and the time in milliseconds between the first and last event stored.
The prior runs used six intake partitions and separate database timing
queries. The new runner records storage time directly.

To replace the snapshot with two new runs, save the output of
`bash docker/stress/run.sh --10m-100` and `bash docker/stress/run.sh` as
`large.log` and `matched.log` respectively. Keep both stdout and stderr.
Run this in Bash at the repository root. Inputs appear in the selector
in file order. The extractor checks completion before writing numerical
aggregates. Keep raw logs out of version control.

```bash
cat large.log matched.log | docker run --rm -i --network none --read-only --cap-drop ALL --user node \
  node:22-bookworm-slim --input-type=module -e "$(cat docs/capture-stress.mjs)" \
  > stress-samples.tmp && mv stress-samples.tmp docs/stress-samples.json
```

Edit [the source](auditflow.src.html) or update the graph, then run this
from the repository root with Docker and Bash.

```bash
bash docs/rebuild-guide.sh
```

[The script](rebuild-guide.sh) sets up [Visual Explainer](https://github.com/nicobailon/visual-explainer)
0.16.0, jsdom and the console fonts in a disposable Node container. It disconnects
the network before copying the guide source, scripts and graph into the
container. [The builder](build-guide.mjs) embeds the map, fonts, diagram and
licenses in one HTML file. [The checks](check-guide.mjs) exercise access
decisions, workload samples, navigation, search, annotations and Markdown output before replacing
`docs/auditflow.html`. The demo stack can stay up during a rebuild.

The quick rebuild uses `--no-check` to skip Visual Explainer's browser preview.
For layout changes, also run `node docs/build-guide.mjs` inside an isolated
build container with Chromium and Playwright Core available to the renderer.
Inspect the preview sheets listed in its output at desktop and phone widths.
Keep the generated HTML alongside its source. The page works offline by itself,
and source links require the rest of the checkout.
