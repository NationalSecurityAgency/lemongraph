// Helpers for LGQL results (arrays of chains; each chain an array of entities).

export function isEdge(entity) {
  return entity.$srcID !== undefined && entity.$tgtID !== undefined;
}

// Collapse an answer into the sets of node and edge ids to highlight.
export function chainIds(chains) {
  const nodes = new Set();
  const edges = new Set();
  for (const chain of chains) {
    for (const e of chain) {
      if (!e || e.$ID === undefined) continue;
      if (isEdge(e)) {
        edges.add(e.$ID);
        nodes.add(e.$srcID);
        nodes.add(e.$tgtID);
      } else {
        nodes.add(e.$ID);
      }
    }
  }
  return { nodes, edges };
}
