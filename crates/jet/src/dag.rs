use crate::window::{Agg, WindowKind};
use std::collections::{HashMap, VecDeque};

const DAG_MAGIC: &[u8; 4] = b"BJDG";
const DAG_VERSION: u8 = 1;
const MAX_VERTICES: usize = 1024;
const MAX_EDGES: usize = 4096;
const MAX_META_BYTES: usize = 1024 * 1024;
const MAX_ITEMS: usize = 65_536;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagItem {
    Data(Vec<u8>),
    Watermark(i64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessorMeta {
    SourceItems(Vec<DagItem>),
    FileSource { path: String },
    SocketSource { addr: String },
    Map,
    Filter,
    Window { kind: WindowKind, agg: Agg },
    Join { retention: i64 },
    SocketSink { addr: String },
    CollectSink,
}

impl ProcessorMeta {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            ProcessorMeta::SourceItems(items) => {
                out.push(1);
                put_u32(&mut out, items.len() as u32);
                for item in items {
                    match item {
                        DagItem::Data(bytes) => {
                            out.push(0);
                            put_bytes(&mut out, bytes);
                        }
                        DagItem::Watermark(w) => {
                            out.push(1);
                            out.extend_from_slice(&w.to_le_bytes());
                        }
                    }
                }
            }
            ProcessorMeta::FileSource { path } => {
                out.push(2);
                put_bytes(&mut out, path.as_bytes());
            }
            ProcessorMeta::SocketSource { addr } => {
                out.push(3);
                put_bytes(&mut out, addr.as_bytes());
            }
            ProcessorMeta::Map => out.push(4),
            ProcessorMeta::Filter => out.push(5),
            ProcessorMeta::Window { kind, agg } => {
                out.push(6);
                match kind {
                    WindowKind::Tumbling { size } => {
                        out.push(0);
                        out.extend_from_slice(&size.to_le_bytes());
                    }
                    WindowKind::Sliding { size, slide } => {
                        out.push(1);
                        out.extend_from_slice(&size.to_le_bytes());
                        out.extend_from_slice(&slide.to_le_bytes());
                    }
                    WindowKind::Session { gap } => {
                        out.push(2);
                        out.extend_from_slice(&gap.to_le_bytes());
                    }
                }
                let agg_tag = match agg {
                    Agg::Sum => 0,
                    Agg::Count => 1,
                    Agg::Min => 2,
                    Agg::Max => 3,
                    Agg::Avg => 4,
                };
                out.push(agg_tag);
            }
            ProcessorMeta::Join { retention } => {
                out.push(7);
                out.extend_from_slice(&retention.to_le_bytes());
            }
            ProcessorMeta::SocketSink { addr } => {
                out.push(8);
                put_bytes(&mut out, addr.as_bytes());
            }
            ProcessorMeta::CollectSink => out.push(9),
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::new(bytes);
        let tag = r.u8()?;
        let meta = match tag {
            1 => {
                let count = r.u32()? as usize;
                if count > MAX_ITEMS || count > r.rem() {
                    return Err("invalid SourceItems count".into());
                }
                let mut items = Vec::with_capacity(count.min(1024));
                for _ in 0..count {
                    match r.u8()? {
                        0 => items.push(DagItem::Data(r.bytes()?)),
                        1 => items.push(DagItem::Watermark(r.i64()?)),
                        t => return Err(format!("unknown DagItem tag {t}")),
                    }
                }
                ProcessorMeta::SourceItems(items)
            }
            2 => ProcessorMeta::FileSource { path: r.string()? },
            3 => ProcessorMeta::SocketSource { addr: r.string()? },
            4 => ProcessorMeta::Map,
            5 => ProcessorMeta::Filter,
            6 => {
                let kind = match r.u8()? {
                    0 => WindowKind::Tumbling { size: r.i64()? },
                    1 => WindowKind::Sliding {
                        size: r.i64()?,
                        slide: r.i64()?,
                    },
                    2 => WindowKind::Session { gap: r.i64()? },
                    t => return Err(format!("unknown WindowKind tag {t}")),
                };
                let agg = match r.u8()? {
                    0 => Agg::Sum,
                    1 => Agg::Count,
                    2 => Agg::Min,
                    3 => Agg::Max,
                    4 => Agg::Avg,
                    t => return Err(format!("unknown Agg tag {t}")),
                };
                ProcessorMeta::Window { kind, agg }
            }
            7 => ProcessorMeta::Join {
                retention: r.i64()?,
            },
            8 => ProcessorMeta::SocketSink { addr: r.string()? },
            9 => ProcessorMeta::CollectSink,
            other => return Err(format!("unknown ProcessorMeta tag {other}")),
        };
        if r.rem() != 0 {
            return Err("trailing bytes in ProcessorMeta".into());
        }
        Ok(meta)
    }
}

#[derive(Debug, Clone)]
pub struct Edge {
    pub source_vertex: String,
    pub source_ordinal: i32,
    pub dest_vertex: String,
    pub dest_ordinal: i32,
    pub priority: i32,
    pub is_buffered: bool,
}

#[derive(Debug, Clone)]
pub struct Vertex {
    pub name: String,
    pub processor_meta: Vec<u8>,
    pub local_parallelism: i32,
}

#[derive(Debug, Clone)]
pub struct Dag {
    pub vertices: Vec<Vertex>,
    pub edges: Vec<Edge>,
}

impl Default for Dag {
    fn default() -> Self {
        Self::new()
    }
}

impl Dag {
    pub fn new() -> Self {
        Self {
            vertices: Vec::new(),
            edges: Vec::new(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(DAG_MAGIC);
        out.push(DAG_VERSION);
        put_u32(&mut out, self.vertices.len() as u32);
        for v in &self.vertices {
            put_bytes(&mut out, v.name.as_bytes());
            put_bytes(&mut out, &v.processor_meta);
            out.extend_from_slice(&v.local_parallelism.to_le_bytes());
        }
        put_u32(&mut out, self.edges.len() as u32);
        for e in &self.edges {
            put_bytes(&mut out, e.source_vertex.as_bytes());
            out.extend_from_slice(&e.source_ordinal.to_le_bytes());
            put_bytes(&mut out, e.dest_vertex.as_bytes());
            out.extend_from_slice(&e.dest_ordinal.to_le_bytes());
            out.extend_from_slice(&e.priority.to_le_bytes());
            out.push(u8::from(e.is_buffered));
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::new(bytes);
        let magic = r.take(4)?;
        if magic != DAG_MAGIC {
            return Err("invalid DAG magic".into());
        }
        let ver = r.u8()?;
        if ver != DAG_VERSION {
            return Err(format!("unsupported DAG version {ver}"));
        }
        let nv = r.u32()? as usize;
        if nv == 0 || nv > MAX_VERTICES || nv > r.rem() / 12 {
            return Err("invalid vertex count".into());
        }
        let mut vertices = Vec::with_capacity(nv.min(256));
        for _ in 0..nv {
            let name = r.string()?;
            let processor_meta = r.bytes()?;
            let local_parallelism = r.i32()?;
            vertices.push(Vertex {
                name,
                processor_meta,
                local_parallelism,
            });
        }
        let ne = r.u32()? as usize;
        if ne > MAX_EDGES || ne > r.rem() / 21 {
            return Err("invalid edge count".into());
        }
        let mut edges = Vec::with_capacity(ne.min(256));
        for _ in 0..ne {
            let source_vertex = r.string()?;
            let source_ordinal = r.i32()?;
            let dest_vertex = r.string()?;
            let dest_ordinal = r.i32()?;
            let priority = r.i32()?;
            let is_buffered = r.u8()? != 0;
            edges.push(Edge {
                source_vertex,
                source_ordinal,
                dest_vertex,
                dest_ordinal,
                priority,
                is_buffered,
            });
        }
        if r.rem() != 0 {
            return Err("trailing bytes in DAG".into());
        }
        Ok(Dag { vertices, edges })
    }

    /// Validate vertices/edges and return vertex indices in topological order.
    pub fn topological_order(&self) -> Result<Vec<usize>, String> {
        if self.vertices.is_empty() {
            return Err("DAG has no vertices".into());
        }
        let mut index_of = HashMap::with_capacity(self.vertices.len());
        for (i, v) in self.vertices.iter().enumerate() {
            if v.name.is_empty() {
                return Err("vertex name must not be empty".into());
            }
            if index_of.insert(v.name.as_str(), i).is_some() {
                return Err(format!("duplicate vertex `{}`", v.name));
            }
        }

        let n = self.vertices.len();
        let mut adj = vec![Vec::new(); n];
        let mut in_deg = vec![0usize; n];
        for e in &self.edges {
            let Some(&src) = index_of.get(e.source_vertex.as_str()) else {
                return Err(format!("unknown source vertex `{}`", e.source_vertex));
            };
            let Some(&dst) = index_of.get(e.dest_vertex.as_str()) else {
                return Err(format!("unknown dest vertex `{}`", e.dest_vertex));
            };
            if src == dst {
                return Err(format!("self-loop on vertex `{}`", e.source_vertex));
            }
            adj[src].push(dst);
            in_deg[dst] += 1;
        }

        let mut q = VecDeque::new();
        for (i, &deg) in in_deg.iter().enumerate() {
            if deg == 0 {
                q.push_back(i);
            }
        }
        let mut order = Vec::with_capacity(n);
        while let Some(u) = q.pop_front() {
            order.push(u);
            for &v in &adj[u] {
                in_deg[v] -= 1;
                if in_deg[v] == 0 {
                    q.push_back(v);
                }
            }
        }
        if order.len() != n {
            return Err("DAG contains a cycle".into());
        }
        Ok(order)
    }
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_u32(out, b.len() as u32);
    out.extend_from_slice(b);
}

struct Reader<'a> {
    b: &'a [u8],
    p: usize,
}

impl<'a> Reader<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, p: 0 }
    }
    fn rem(&self) -> usize {
        self.b.len().saturating_sub(self.p)
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self
            .p
            .checked_add(n)
            .ok_or_else(|| "offset overflow".to_string())?;
        let slice = self
            .b
            .get(self.p..end)
            .ok_or_else(|| "unexpected EOF".to_string())?;
        self.p = end;
        Ok(slice)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, String> {
        let s = self.take(4)?;
        Ok(u32::from_le_bytes(s.try_into().unwrap()))
    }
    fn i32(&mut self) -> Result<i32, String> {
        let s = self.take(4)?;
        Ok(i32::from_le_bytes(s.try_into().unwrap()))
    }
    fn i64(&mut self) -> Result<i64, String> {
        let s = self.take(8)?;
        Ok(i64::from_le_bytes(s.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let len = self.u32()? as usize;
        if len > MAX_META_BYTES || len > self.rem() {
            return Err("byte field exceeds bounds".into());
        }
        Ok(self.take(len)?.to_vec())
    }
    fn string(&mut self) -> Result<String, String> {
        let b = self.bytes()?;
        String::from_utf8(b).map_err(|_| "invalid UTF-8".into())
    }
}
