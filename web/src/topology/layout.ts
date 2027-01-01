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

type PlacedEdge = LayoutEdge & {
  points: Point[]
}

function nodeSign(value: number): number {
  if (value > 0) return 1
  if (value < 0) return -1
  return 0
}

function edgeKey(edge: LayoutEdge): string {
  return `${edge.from}\u0000${edge.to}\u0000${edge.edge_kind}`
}

function dedupe(points: readonly Point[]): Point[] {
  const result: Point[] = []
  for (const point of points) {
    const previous = result[result.length - 1]
    if (!previous || previous.x !== point.x || previous.y !== point.y) {
      result.push({ x: point.x, y: point.y })
    }
  }
  return result
}

function bottomContourOffset(kind: string): number {
  return kind === 'gate' ? 68 : NODE_H
}

function rightPort(position: Point): Point {
  return { x: position.x + NODE_W, y: position.y + NODE_H / 2 }
}

function leftPort(position: Point, portY?: number): Point {
  return { x: position.x, y: portY ?? position.y + NODE_H / 2 }
}

function bottomPort(position: Point, kind: string): Point {
  return { x: position.x + NODE_W / 2, y: position.y + bottomContourOffset(kind) }
}

function toward(fromY: number, toY: number, laneX: number): Point[] {
  const delta = toY - fromY
  const direction = nodeSign(delta)
  const magnitude = Math.abs(delta)
  if (magnitude === 0) return []
  if (magnitude >= 2 * CHAMFER) {
    return [
      { x: laneX - CHAMFER, y: fromY },
      { x: laneX, y: fromY + direction * CHAMFER },
      { x: laneX, y: toY - direction * CHAMFER },
      { x: laneX + CHAMFER, y: toY },
    ]
  }
  return [
    { x: laneX - CHAMFER, y: fromY },
    { x: laneX, y: fromY + direction * CHAMFER },
    { x: laneX, y: toY },
  ]
}

export function computeTopologyLayout(
  nodes: readonly LayoutNode[],
  edges: readonly LayoutEdge[],
  prevPositions?: ReadonlyMap<string, Point>,
): TopologyLayout {
  if (nodes.length === 0) return { positions: new Map(), edges: [] }

  const nodeByID = new Map<string, LayoutNode>()
  let maxCol = 0
  for (const node of nodes) {
    nodeByID.set(node.id, node)
    if (node.col > maxCol) maxCol = node.col
  }
  const validEdges = edges.filter(edge => nodeByID.has(edge.from) && nodeByID.has(edge.to))

  const frozenPosition = (id: string): Point | undefined => {
    const point = prevPositions?.get(id)
    return point ? { x: point.x, y: point.y } : undefined
  }

  const columns = new Map<number, string[]>()
  for (let col = 0; col <= maxCol; col += 1) columns.set(col, [])
  for (const node of nodes) columns.get(node.col)!.push(node.id)
  for (let col = 0; col <= maxCol; col += 1) {
    columns.get(col)!.sort((left, right) => {
      const leftFrozen = frozenPosition(left)
      const rightFrozen = frozenPosition(right)
      if (leftFrozen && rightFrozen) {
        return leftFrozen.y - rightFrozen.y || left.localeCompare(right)
      }
      if (leftFrozen) return -1
      if (rightFrozen) return 1
      return left.localeCompare(right)
    })
  }

  const ranks = new Map<string, number>()
  const refreshRanks = (col: number) => {
    const ids = columns.get(col) ?? []
    for (const [index, id] of ids.entries()) ranks.set(id, index)
  }
  for (let col = 0; col <= maxCol; col += 1) refreshRanks(col)

  const forwardInputs = new Map<string, string[]>()
  const backwardOutputs = new Map<string, string[]>()
  for (const edge of validEdges) {
    const source = nodeByID.get(edge.from)!
    const target = nodeByID.get(edge.to)!
    if (source.col < target.col) {
      const inputs = forwardInputs.get(target.id) ?? []
      inputs.push(source.id)
      forwardInputs.set(target.id, inputs)
      const outputs = backwardOutputs.get(source.id) ?? []
      outputs.push(target.id)
      backwardOutputs.set(source.id, outputs)
    }
  }

  const reorderColumn = (col: number, neighbors: Map<string, string[]>) => {
    const ids = columns.get(col) ?? []
    const currentIndex = new Map(ids.map((id, index) => [id, index]))
    const keyed = ids.map(id => {
      const frozen = frozenPosition(id)
      if (frozen) return { id, key: frozen.y }
      const connected = neighbors.get(id) ?? []
      if (connected.length === 0) {
        return { id, key: (currentIndex.get(id) ?? 0) * ROW_STRIDE }
      }
      const neighborRanks = connected.map(neighbor => ranks.get(neighbor) ?? 0).sort((left, right) => left - right)
      const mean = neighborRanks.reduce((total, rank) => total + rank, 0) / neighborRanks.length
      return { id, key: mean * ROW_STRIDE }
    })
    keyed.sort((left, right) => left.key - right.key || left.id.localeCompare(right.id))
    columns.set(col, keyed.map(entry => entry.id))
    refreshRanks(col)
  }

  for (let col = 1; col <= maxCol; col += 1) reorderColumn(col, forwardInputs)
  for (let col = maxCol - 1; col >= 0; col -= 1) reorderColumn(col, backwardOutputs)

  const positions = new Map<string, Point>()
  for (const node of nodes) {
    const frozen = frozenPosition(node.id)
    if (frozen) positions.set(node.id, frozen)
  }
  for (let col = 0; col <= maxCol; col += 1) {
    const ids = columns.get(col) ?? []
    const occupied = ids
      .map(id => positions.get(id))
      .filter((point): point is Point => point !== undefined)
      .map(point => point.y)
    for (const id of ids) {
      if (positions.has(id)) continue
      let slot = 0
      let y = 0
      for (;;) {
        y = slot * ROW_STRIDE
        if (occupied.every(existing => Math.abs(y - existing) >= ROW_STRIDE)) break
        slot += 1
      }
      positions.set(id, { x: col * COL_STRIDE, y })
      occupied.push(y)
    }
  }

  // Assign ordered input ports on every gate's left flat contour.
  const gatePorts = new Map<string, number>()
  for (const node of nodes) {
    if (node.kind !== 'gate') continue
    const position = positions.get(node.id)!
    const incoming = validEdges
      .filter(edge => {
        const source = nodeByID.get(edge.from)!
        const target = nodeByID.get(edge.to)!
        return edge.to === node.id
          && source.col < target.col
          && edge.edge_kind !== 'feedback'
          && edge.edge_kind !== 'retire'
      })
      .sort((left, right) => {
        const leftY = positions.get(left.from)!.y
        const rightY = positions.get(right.from)!.y
        return leftY - rightY || left.from.localeCompare(right.from) || edgeKey(left).localeCompare(edgeKey(right))
      })
    const center = position.y + NODE_H / 2
    const count = incoming.length
    for (const [index, edge] of incoming.entries()) {
      const offset = (index - (count - 1) / 2) * GATE_PORT_GAP
      gatePorts.set(edgeKey(edge), center + offset)
    }
  }

  // Assign deterministic corridor lanes for each non-standard edge family.
  const isFeedbackEdge = (edge: LayoutEdge): boolean => {
    const source = nodeByID.get(edge.from)!
    const target = nodeByID.get(edge.to)!
    return edge.edge_kind === 'feedback' || edge.edge_kind === 'retire' || target.col < source.col
  }
  const isSameColumnEdge = (edge: LayoutEdge): boolean => {
    if (isFeedbackEdge(edge)) return false
    const source = nodeByID.get(edge.from)!
    const target = nodeByID.get(edge.to)!
    return target.col === source.col
  }
  const isCrossColumnEdge = (edge: LayoutEdge): boolean => {
    if (isFeedbackEdge(edge) || isSameColumnEdge(edge)) return false
    const source = nodeByID.get(edge.from)!
    const target = nodeByID.get(edge.to)!
    return target.col - source.col >= 2
  }
  const isAdjacentEdge = (edge: LayoutEdge): boolean => !isFeedbackEdge(edge) && !isSameColumnEdge(edge) && !isCrossColumnEdge(edge)

  const sortedEdgeIndices = (predicate: (edge: LayoutEdge) => boolean): number[] =>
    validEdges
      .map((edge, index) => ({ edge, index }))
      .filter(({ edge }) => predicate(edge))
      .sort((left, right) => edgeKey(left.edge).localeCompare(edgeKey(right.edge)) || left.index - right.index)
      .map(({ index }) => index)

  const feedbackLane = new Map<number, number>()
  for (const [lane, index] of sortedEdgeIndices(isFeedbackEdge).entries()) feedbackLane.set(index, lane)
  const sameColumnLane = new Map<number, number>()
  for (const [lane, index] of sortedEdgeIndices(isSameColumnEdge).entries()) sameColumnLane.set(index, lane)
  const crossColumnLane = new Map<number, number>()
  for (const [lane, index] of sortedEdgeIndices(isCrossColumnEdge).entries()) crossColumnLane.set(index, lane)

  // Group adjacent forward edges by destination and assign non-crossing vertical lanes.
  const adjacentTargets = new Map<string, number[]>()
  for (const [index, edge] of validEdges.entries()) {
    if (!isAdjacentEdge(edge)) continue
    const list = adjacentTargets.get(edge.to) ?? []
    list.push(index)
    adjacentTargets.set(edge.to, list)
  }
  const adjacentLane = new Map<number, number>()
  for (const [targetID, indices] of adjacentTargets) {
    const targetNode = nodeByID.get(targetID)!
    const targetPosition = positions.get(targetID)!
    const sorted = [...indices].sort((left, right) => {
      const leftEdge = validEdges[left]
      const rightEdge = validEdges[right]
      const leftY = positions.get(leftEdge.from)!.y
      const rightY = positions.get(rightEdge.from)!.y
      return leftY - rightY || leftEdge.from.localeCompare(rightEdge.from) || left - right
    })
    const ports = sorted.map(index => {
      const edge = validEdges[index]
      return targetNode.kind === 'gate'
        ? gatePorts.get(edgeKey(edge)) ?? targetPosition.y + NODE_H / 2
        : targetPosition.y + NODE_H / 2
    })
    const sources = sorted.map(index => positions.get(validEdges[index].from)!.y + NODE_H / 2)
    const averagePort = ports.reduce((total, value) => total + value, 0) / ports.length
    const averageSource = sources.reduce((total, value) => total + value, 0) / sources.length
    const portsAbove = averagePort < averageSource
    for (const [rank, index] of sorted.entries()) {
      adjacentLane.set(index, portsAbove ? sorted.length - 1 - rank : rank)
    }
  }

  const maxNodeBottom = Math.max(...[...positions.values()].map(point => point.y + NODE_H))
  const busBaseY = maxNodeBottom + 48

  const routed: PlacedEdge[] = []
  for (const [index, edge] of validEdges.entries()) {
    const sourceNode = nodeByID.get(edge.from)!
    const targetNode = nodeByID.get(edge.to)!
    const sourcePosition = positions.get(edge.from)!
    const targetPosition = positions.get(edge.to)!
    const start = rightPort(sourcePosition)
    const targetPortY = targetNode.kind === 'gate'
      ? gatePorts.get(edgeKey(edge)) ?? targetPosition.y + NODE_H / 2
      : targetPosition.y + NODE_H / 2
    const end = leftPort(targetPosition, targetPortY)

    if (isFeedbackEdge(edge)) {
      const laneY = busBaseY + (feedbackLane.get(index) ?? 0) * BUS_LANE_GAP
      const bottomStart = bottomPort(sourcePosition, sourceNode.kind)
      const bottomEnd = bottomPort(targetPosition, targetNode.kind)
      const points = dedupe([
        bottomStart,
        { x: bottomStart.x, y: laneY },
        { x: bottomEnd.x, y: laneY },
        bottomEnd,
      ])
      routed.push({ ...edge, points })
      continue
    }

    if (isSameColumnEdge(edge)) {
      const corridorX = targetPosition.x + NODE_W + CORRIDOR_MARGIN + (sameColumnLane.get(index) ?? 0) * 16
      const direction = nodeSign(end.y - start.y)
      const points = direction === 0
        ? dedupe([start, { x: corridorX, y: start.y }, { x: corridorX, y: end.y }, end])
        : dedupe([
            start,
            { x: corridorX - CHAMFER, y: start.y },
            { x: corridorX, y: start.y + direction * CHAMFER },
            { x: corridorX, y: end.y - direction * CHAMFER },
            { x: corridorX - CHAMFER, y: end.y },
            end,
          ])
      routed.push({ ...edge, points })
      continue
    }

    if (isCrossColumnEdge(edge)) {
      const intermediate: Point[] = []
      for (const node of nodes) {
        if (node.col > sourceNode.col && node.col < targetNode.col) {
          const point = positions.get(node.id)
          if (point) intermediate.push(point)
        }
      }
      if (intermediate.length === 0) {
        if (start.y === end.y) {
          routed.push({ ...edge, points: [start, end] })
          continue
        }
        const laneX = (start.x + end.x) / 2
        routed.push({ ...edge, points: dedupe([start, ...toward(start.y, end.y, laneX), end]) })
        continue
      }
      const minY = Math.min(...intermediate.map(point => point.y))
      const maxY = Math.max(...intermediate.map(point => point.y + NODE_H))
      const lane = crossColumnLane.get(index) ?? 0
      const upper = minY - CORRIDOR_MARGIN - lane * 16
      const lower = maxY + CORRIDOR_MARGIN + lane * 16
      const excursion = (y: number) => Math.abs(start.y - y) + Math.abs(end.y - y)
      const corridorY = excursion(lower) <= excursion(upper) ? lower : upper
      const firstX = start.x + 16
      const lastX = end.x - 16
      const points: Point[] = [start]
      const verticalStart = nodeSign(corridorY - start.y)
      if (verticalStart !== 0) {
        points.push(
          { x: firstX - CHAMFER, y: start.y },
          { x: firstX, y: start.y + verticalStart * CHAMFER },
          { x: firstX, y: corridorY - verticalStart * CHAMFER },
          { x: firstX + CHAMFER, y: corridorY },
        )
      } else {
        points.push({ x: firstX, y: start.y })
      }
      const verticalEnd = nodeSign(end.y - corridorY)
      if (verticalEnd !== 0) {
        points.push(
          { x: lastX - CHAMFER, y: corridorY },
          { x: lastX, y: corridorY + verticalEnd * CHAMFER },
          { x: lastX, y: end.y - verticalEnd * CHAMFER },
          { x: lastX + CHAMFER, y: end.y },
        )
      } else {
        points.push({ x: lastX, y: corridorY })
      }
      points.push(end)
      routed.push({ ...edge, points: dedupe(points) })
      continue
    }

    // Adjacent forward edge.
    const lane = adjacentLane.get(index) ?? 0
    const verticalX = targetPosition.x - 16 - lane * 16
    const points = start.y === end.y
      ? [start, end]
      : dedupe([start, ...toward(start.y, end.y, verticalX), end])
    routed.push({ ...edge, points })
  }

  const orderedIds = nodes.map(node => node.id).sort((left, right) => left.localeCompare(right))
  const orderedPositions = new Map<string, Point>()
  for (const id of orderedIds) orderedPositions.set(id, positions.get(id)!)

  return { positions: orderedPositions, edges: routed }
}
