export const NODE_W = 160
export const NODE_H = 76
export const COL_GAP = 220
export const COL_STRIDE = NODE_W + COL_GAP
export const ROW_GAP = 88
export const ROW_STRIDE = NODE_H + ROW_GAP
export const CORRIDOR_MARGIN = 36
export const BUS_LANE_GAP = 24
export const CHAMFER = 8
export const GATE_PORT_GAP = 14

export interface Point {
  x: number
  y: number
}

export interface LayoutNode {
  id: string
  kind: string
  col: number
}

export interface LayoutEdge {
  from: string
  to: string
  edge_kind: string
}

export interface TopologyLayout {
  /** Top-left of the full node bounds, keyed by node ID. */
  positions: ReadonlyMap<string, Point>
  /** Source-to-destination polylines, including ports and chamfer vertices. */
  edges: readonly (LayoutEdge & { points: readonly Point[] })[]
}

export function computeTopologyLayout(
  _nodes: readonly LayoutNode[],
  _edges: readonly LayoutEdge[],
  _prevPositions?: ReadonlyMap<string, Point>,
): TopologyLayout {
  return { positions: new Map(), edges: [] }
}
