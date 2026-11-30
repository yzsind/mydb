//! Runtime-gated SME F32 outer products for the IVF coarse quantizer.
//! Packed panels use the OS streaming vector length, with no fixed CPU shape.

use super::centroids::RowRef;
use std::sync::OnceLock;

std::arch::global_asm!(
    r#"
    .text
    .p2align 2
    .globl _mydb_ivf_sme_lanes
_mydb_ivf_sme_lanes:
    .arch_extension sme
    rdsvl x0, #1
    lsr x0, x0, #2
    ret

    .p2align 2
    .globl _mydb_ivf_sme_dot
_mydb_ivf_sme_dot:
    .arch_extension sme
    // Private non-streaming entry: Rust has no live ZA state. SMSTART clears
    // the Z aliases of the callee-saved D8-D15, so preserve them explicitly.
    stp d8, d9, [sp, #-64]!
    stp d10, d11, [sp, #16]
    stp d12, d13, [sp, #32]
    stp d14, d15, [sp, #48]
    smstart
    ptrue p0.s
    cntw x9
1:
    zero {{za}}
    mov x5, x0
    mov x6, #0
2:
    ld1w {{z0.s}}, p0/z, [x5]
    ld1w {{z1.s}}, p0/z, [x1]
    fmopa za0.s, p0/m, p0/m, z0.s, z1.s
    addvl x5, x5, #1
    addvl x1, x1, #1
    add x6, x6, #1
    cmp x6, x2
    b.lo 2b
    mov w12, #0
3:
    st1w {{za0h.s[w12, 0]}}, p0, [x4]
    addvl x4, x4, #1
    add w12, w12, #1
    cmp x12, x9
    b.lo 3b
    subs x3, x3, #1
    b.ne 1b
    smstop
    ldp d10, d11, [sp, #16]
    ldp d12, d13, [sp, #32]
    ldp d14, d15, [sp, #48]
    ldp d8, d9, [sp], #64
    ret
"#
);

unsafe extern "C" {
    fn mydb_ivf_sme_lanes() -> usize;
    fn mydb_ivf_sme_dot(
        rows: *const f32,
        centers: *const f32,
        dim: usize,
        panels: usize,
        out: *mut f32,
    );
}

#[derive(Debug)]
pub(super) struct SmeCenters {
    data: Vec<f32>,
    pub(super) lanes: usize,
    pub(super) panels: usize,
}

impl SmeCenters {
    pub(super) fn new(centers: &[f32], dim: usize) -> Option<Self> {
        static AVAILABLE: OnceLock<bool> = OnceLock::new();
        let available = *AVAILABLE.get_or_init(|| unsafe {
            let mut value: libc::c_int = 0;
            let mut len = std::mem::size_of_val(&value);
            libc::sysctlbyname(
                c"hw.optional.arm.SME_F32F32".as_ptr(),
                (&mut value as *mut libc::c_int).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            ) == 0
                && value != 0
                && super::distance::brute_sme_available()
        });
        if !available || dim < 16 || centers.len() / dim < 16 {
            return None;
        }
        // SAFETY: Darwin advertises and manages SME F32 state.
        let lanes = unsafe { mydb_ivf_sme_lanes() };
        if !(4..=64).contains(&lanes) {
            return None;
        }
        let panels = (centers.len() / dim).div_ceil(lanes);
        let mut data = vec![0.0; panels * dim * lanes];
        for (c, center) in centers.chunks_exact(dim).enumerate() {
            for (k, &value) in center.iter().enumerate() {
                data[(c / lanes * dim + k) * lanes + c % lanes] = value;
            }
        }
        Some(Self {
            data,
            lanes,
            panels,
        })
    }

    /// Pack at most one tile of unaligned rows, including zero padding.
    pub(super) fn pack(&self, rows: &[RowRef<'_>], dim: usize, out: &mut [f32]) {
        out.fill(0.0);
        for (r, row) in rows.iter().enumerate() {
            for k in 0..dim {
                // SAFETY: RowRef proves `dim` readable, possibly unaligned f32s.
                out[k * self.lanes + r] = unsafe { row.read(k) };
            }
        }
    }

    /// One streaming-mode entry scores a whole tile against every centroid.
    pub(super) fn dots(&self, packed: &[f32], dim: usize, out: &mut [f32]) {
        assert_eq!(packed.len(), dim * self.lanes);
        assert_eq!(out.len(), self.panels * self.lanes * self.lanes);
        // SAFETY: preparation proved SME support and the slices bound every
        // panel load/store, including padded rows and centroids.
        unsafe {
            mydb_ivf_sme_dot(
                packed.as_ptr(),
                self.data.as_ptr(),
                dim,
                self.panels,
                out.as_mut_ptr(),
            );
        }
    }
}
