import type { CameraMatrix } from './starMapTorus';

export interface TorusWebGLRenderParams {
  width: number;
  height: number;
  dpr: number;
  majorR: number;
  minorRatio: number;
  camDistRatio: number;
  originX: number;
  originY: number;
  yaw: number;
  flowTime: number;
  camera: CameraMatrix;
  turbulence?: number;
}

export interface TorusWebGLRenderer {
  render: (params: TorusWebGLRenderParams) => boolean;
  isContextLost: () => boolean;
  dispose: () => void;
}

const STREAM_COUNT = 3200;
const SEGMENTS = 11;
const POINT_COUNT = 1800;

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const SHARED_GLSL = `
  vec3 nebulaNoise(vec3 p) {
    float n1 = sin(p.x * 2.15 + p.y * 1.75 + p.z * 1.35);
    float n2 = cos(p.y * 2.35 - p.z * 1.90 + p.x * 1.15);
    float n3 = sin(p.z * 2.55 + p.x * 1.55 - p.y * 1.85);
    float n4 = cos(p.x * 4.40 - p.y * 3.80 + p.z * 3.20) * 0.45;
    float n5 = sin(p.y * 4.75 + p.z * 3.95 - p.x * 2.95) * 0.45;
    float n6 = cos(p.z * 4.15 - p.x * 3.55 + p.y * 4.25) * 0.45;
    return vec3(n1 + n4, n2 + n5, n3 + n6);
  }

  vec3 evalFlowTorus(
    vec4 seed,
    float flowT,
    float yaw,
    float minorRatio,
    float turb,
    out float radialMask,
    out vec3 normalOut
  ) {
    // seed: x=u0, y=v0, z=shellLayer(-1..1), w=speedMul
    // Poloidal vortex flow: outer rim -> front face -> dives into inner black-hole throat -> back -> outer rim
    float v = seed.y + flowT * (1.18 * seed.w);
    float u = seed.x + yaw + flowT * (0.14 * seed.w) + 0.34 * sin(v) + 0.14 * seed.z * cos(v);

    float r = minorRatio + seed.z * (minorRatio * 0.34);
    float cosV = cos(v);
    float sinV = sin(v);
    float cosU = cos(u);
    float sinU = sin(u);

    // 0 inside inner throat, 1 on outer rim
    radialMask = smoothstep(-0.96, 0.85, cosV);

    float ring = 1.0 + r * cosV;
    vec3 p = vec3(ring * cosU, ring * sinU, r * sinV);
    normalOut = normalize(vec3(cosV * cosU, cosV * sinU, sinV));

    // Organic wispy nebula displacement (stronger on outer rim, tighter inside vortex throat)
    vec3 n = nebulaNoise(p * 2.05 + vec3(flowT * 0.16, -flowT * 0.12, seed.z * 2.3));
    p += n * (0.088 * turb * (0.28 + 0.92 * radialMask));
    return p;
  }

  vec3 applyCamera(vec3 p, vec3 r0, vec3 r1, vec3 r2) {
    return vec3(dot(r0, p), dot(r1, p), dot(r2, p));
  }
`;

const LINE_VS = `
  precision highp float;
  attribute vec4 aSeed;
  attribute vec4 aMeta; // x=segT(0..1), y=trailLen, z=tint, w=bright

  uniform float uFlowTime;
  uniform float uYaw;
  uniform float uMinorRatio;
  uniform float uCamDist;
  uniform float uMajorR;
  uniform float uTurb;
  uniform vec2 uOrigin;
  uniform vec2 uViewport;
  uniform vec3 uCamRow0;
  uniform vec3 uCamRow1;
  uniform vec3 uCamRow2;

  varying float vAlpha;
  varying float vTint;
  varying float vRim;
  varying float vDepth;

  ${SHARED_GLSL}

  void main() {
    float segT = aMeta.x;
    float trailLen = aMeta.y;
    float sampleT = uFlowTime - (1.0 - segT) * trailLen;

    float rMask;
    vec3 normLocal;
    vec3 pos = evalFlowTorus(aSeed, sampleT, uYaw, uMinorRatio, uTurb, rMask, normLocal);

    vec3 rp = applyCamera(pos, uCamRow0, uCamRow1, uCamRow2);
    vec3 rn = applyCamera(normLocal, uCamRow0, uCamRow1, uCamRow2);

    float sc = (uCamDist / max(0.6, uCamDist - rp.z)) * uMajorR;
    float sx = uOrigin.x + rp.x * sc;
    float sy = uOrigin.y - rp.y * sc;

    float ndcX = (sx / max(1.0, uViewport.x)) * 2.0 - 1.0;
    float ndcY = 1.0 - (sy / max(1.0, uViewport.y)) * 2.0;
    gl_Position = vec4(ndcX, ndcY, 0.0, 1.0);

    float maxExt = 1.0 + uMinorRatio;
    float depth = clamp((rp.z + maxExt) / (2.0 * maxExt), 0.0, 1.0);
    float facing = rn.z;
    float rim = pow(clamp(1.0 - abs(facing), 0.0, 1.0), 1.65);

    // Smooth filament taper: bright wispy head, fading tail
    float along = pow(segT, 1.55) * smoothstep(1.02, 0.88, segT);
    float frontBoost = facing > -0.06 ? (0.34 + 0.56 * depth + 0.34 * rim) : (0.09 + 0.14 * depth);
    float throatDim = 0.36 + 0.64 * rMask;

    vAlpha = along * frontBoost * throatDim * aMeta.w * 0.58;
    vTint = aMeta.z;
    vRim = rim;
    vDepth = depth;
  }
`;

const LINE_FS = `
  precision mediump float;
  varying float vAlpha;
  varying float vTint;
  varying float vRim;
  varying float vDepth;

  void main() {
    // SentinelPerp cosmic lavender-ice palette with subtle cyan sheen on grazing edges
    vec3 deepViolet = vec3(0.58, 0.55, 0.88);
    vec3 lavender   = vec3(0.76, 0.74, 0.96);
    vec3 iceCyan    = vec3(0.52, 0.86, 0.98);
    vec3 rimWhite   = vec3(0.95, 0.96, 1.00);

    vec3 baseCol = mix(deepViolet, mix(lavender, iceCyan, vTint * 0.55), 0.32 + 0.68 * vDepth);
    vec3 finalCol = mix(baseCol, rimWhite, vRim * 0.52);
    gl_FragColor = vec4(finalCol, vAlpha);
  }
`;

const POINT_VS = `
  precision highp float;
  attribute vec4 aSeed;
  attribute vec4 aMeta; // x=size, y=isSpark, z=colorIdx(0..4), w=bright

  uniform float uFlowTime;
  uniform float uYaw;
  uniform float uMinorRatio;
  uniform float uCamDist;
  uniform float uMajorR;
  uniform float uTurb;
  uniform float uDpr;
  uniform vec2 uOrigin;
  uniform vec2 uViewport;
  uniform vec3 uCamRow0;
  uniform vec3 uCamRow1;
  uniform vec3 uCamRow2;

  varying float vAlpha;
  varying vec3 vColor;

  ${SHARED_GLSL}

  vec3 sparkColor(float idx) {
    if (idx < 0.5) return vec3(0.18, 0.90, 0.84); // cyan #2EE6D6
    if (idx < 1.5) return vec3(0.22, 1.00, 0.53); // green #39FF88
    if (idx < 2.5) return vec3(1.00, 0.69, 0.13); // amber #FFB020
    if (idx < 3.5) return vec3(1.00, 0.23, 0.42); // rose #FF3B6B
    return vec3(0.72, 0.58, 0.96);                // violet #B794F6
  }

  void main() {
    float rMask;
    vec3 normLocal;
    vec3 pos = evalFlowTorus(aSeed, uFlowTime, uYaw, uMinorRatio, uTurb, rMask, normLocal);
    if (aMeta.y > 0.5) {
      pos *= 1.05;
    }

    vec3 rp = applyCamera(pos, uCamRow0, uCamRow1, uCamRow2);
    float sc = (uCamDist / max(0.6, uCamDist - rp.z)) * uMajorR;
    float sx = uOrigin.x + rp.x * sc;
    float sy = uOrigin.y - rp.y * sc;

    float ndcX = (sx / max(1.0, uViewport.x)) * 2.0 - 1.0;
    float ndcY = 1.0 - (sy / max(1.0, uViewport.y)) * 2.0;
    gl_Position = vec4(ndcX, ndcY, 0.0, 1.0);

    float maxExt = 1.0 + uMinorRatio;
    float depth = clamp((rp.z + maxExt) / (2.0 * maxExt), 0.0, 1.0);
    float perspScale = uCamDist / max(0.6, uCamDist - rp.z);

    gl_PointSize = aMeta.x * perspScale * uDpr * (0.72 + 0.55 * depth);

    if (aMeta.y > 0.5) {
      vColor = sparkColor(aMeta.z);
      vAlpha = (0.35 + 0.55 * depth) * aMeta.w;
    } else {
      vColor = mix(vec3(0.64, 0.62, 0.92), vec3(0.95, 0.96, 1.00), depth);
      vAlpha = (0.12 + 0.50 * depth) * (0.35 + 0.65 * rMask) * aMeta.w;
    }
  }
`;

const POINT_FS = `
  precision mediump float;
  varying float vAlpha;
  varying vec3 vColor;

  void main() {
    vec2 d = gl_PointCoord - vec2(0.5);
    float r = length(d);
    if (r > 0.5) discard;
    float glow = pow(1.0 - r * 2.0, 2.0);
    gl_FragColor = vec4(vColor, vAlpha * glow);
  }
`;

function compileShader(gl: WebGLRenderingContext, type: number, src: string): WebGLShader | null {
  const shader = gl.createShader(type);
  if (!shader) return null;
  gl.shaderSource(shader, src);
  gl.compileShader(shader);
  if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) {
    gl.deleteShader(shader);
    return null;
  }
  return shader;
}

function linkProgram(gl: WebGLRenderingContext, vsSrc: string, fsSrc: string): WebGLProgram | null {
  const vs = compileShader(gl, gl.VERTEX_SHADER, vsSrc);
  const fs = compileShader(gl, gl.FRAGMENT_SHADER, fsSrc);
  if (!vs || !fs) {
    if (vs) gl.deleteShader(vs);
    if (fs) gl.deleteShader(fs);
    return null;
  }
  const prog = gl.createProgram();
  if (!prog) {
    gl.deleteShader(vs);
    gl.deleteShader(fs);
    return null;
  }
  gl.attachShader(prog, vs);
  gl.attachShader(prog, fs);
  gl.linkProgram(prog);
  gl.deleteShader(vs);
  gl.deleteShader(fs);
  if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) {
    gl.deleteProgram(prog);
    return null;
  }
  return prog;
}

export function createTorusWebGLRenderer(canvas: HTMLCanvasElement): TorusWebGLRenderer | null {
  let gl: WebGLRenderingContext | null = null;
  try {
    gl = canvas.getContext('webgl', {
      alpha: true,
      antialias: true,
      premultipliedAlpha: false,
      preserveDrawingBuffer: true,
    });
  } catch {
    return null;
  }
  if (!gl) return null;

  const lineProg = linkProgram(gl, LINE_VS, LINE_FS);
  const pointProg = linkProgram(gl, POINT_VS, POINT_FS);
  if (!lineProg || !pointProg) {
    if (lineProg) gl.deleteProgram(lineProg);
    if (pointProg) gl.deleteProgram(pointProg);
    return null;
  }

  const rand = mulberry32(0x51a70f13);

  const lineVertCount = STREAM_COUNT * SEGMENTS * 2;
  const lineSeedData = new Float32Array(lineVertCount * 4);
  const lineMetaData = new Float32Array(lineVertCount * 4);
  let ptr = 0;
  for (let i = 0; i < STREAM_COUNT; i++) {
    const u0 = rand() * Math.PI * 2;
    const v0 = rand() * Math.PI * 2;
    const shell = (rand() + rand() + rand()) / 1.5 - 1.0;
    const speedMul = 0.62 + rand() * 0.78;
    const trailLen = 0.16 + rand() * 0.28;
    const tint = rand();
    const bright = 0.55 + rand() * 0.65;

    for (let s = 0; s < SEGMENTS; s++) {
      const t0 = s / SEGMENTS;
      const t1 = (s + 1) / SEGMENTS;
      for (let k = 0; k < 2; k++) {
        lineSeedData[ptr] = u0;
        lineSeedData[ptr + 1] = v0;
        lineSeedData[ptr + 2] = shell;
        lineSeedData[ptr + 3] = speedMul;

        lineMetaData[ptr] = k === 0 ? t0 : t1;
        lineMetaData[ptr + 1] = trailLen;
        lineMetaData[ptr + 2] = tint;
        lineMetaData[ptr + 3] = bright;
        ptr += 4;
      }
    }
  }

  const lineSeedBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, lineSeedBuf);
  gl.bufferData(gl.ARRAY_BUFFER, lineSeedData, gl.STATIC_DRAW);

  const lineMetaBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, lineMetaBuf);
  gl.bufferData(gl.ARRAY_BUFFER, lineMetaData, gl.STATIC_DRAW);

  const ptSeedData = new Float32Array(POINT_COUNT * 4);
  const ptMetaData = new Float32Array(POINT_COUNT * 4);
  for (let i = 0; i < POINT_COUNT; i++) {
    const isSpark = i >= POINT_COUNT - 110 ? 1.0 : 0.0;
    const u0 = rand() * Math.PI * 2;
    const v0 = rand() * Math.PI * 2;
    const shell = isSpark ? 0.35 + rand() * 0.75 : (rand() + rand()) - 1.0;
    const speedMul = isSpark ? 0.45 + rand() * 0.45 : 0.6 + rand() * 0.8;
    const p = i * 4;
    ptSeedData[p] = u0;
    ptSeedData[p + 1] = v0;
    ptSeedData[p + 2] = shell;
    ptSeedData[p + 3] = speedMul;

    ptMetaData[p] = isSpark ? 3.8 + rand() * 2.8 : 2.0 + rand() * 2.2;
    ptMetaData[p + 1] = isSpark;
    ptMetaData[p + 2] = Math.floor(rand() * 5);
    ptMetaData[p + 3] = isSpark ? 0.72 : 0.42 + rand() * 0.52;
  }

  const ptSeedBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, ptSeedBuf);
  gl.bufferData(gl.ARRAY_BUFFER, ptSeedData, gl.STATIC_DRAW);

  const ptMetaBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, ptMetaBuf);
  gl.bufferData(gl.ARRAY_BUFFER, ptMetaData, gl.STATIC_DRAW);

  const getUniforms = (prog: WebGLProgram) => ({
    aSeed: gl.getAttribLocation(prog, 'aSeed'),
    aMeta: gl.getAttribLocation(prog, 'aMeta'),
    uFlowTime: gl.getUniformLocation(prog, 'uFlowTime'),
    uYaw: gl.getUniformLocation(prog, 'uYaw'),
    uMinorRatio: gl.getUniformLocation(prog, 'uMinorRatio'),
    uCamDist: gl.getUniformLocation(prog, 'uCamDist'),
    uMajorR: gl.getUniformLocation(prog, 'uMajorR'),
    uTurb: gl.getUniformLocation(prog, 'uTurb'),
    uDpr: gl.getUniformLocation(prog, 'uDpr'),
    uOrigin: gl.getUniformLocation(prog, 'uOrigin'),
    uViewport: gl.getUniformLocation(prog, 'uViewport'),
    uCamRow0: gl.getUniformLocation(prog, 'uCamRow0'),
    uCamRow1: gl.getUniformLocation(prog, 'uCamRow1'),
    uCamRow2: gl.getUniformLocation(prog, 'uCamRow2'),
  });

  const lineLoc = getUniforms(lineProg);
  const ptLoc = getUniforms(pointProg);

  gl.enable(gl.BLEND);
  gl.blendFuncSeparate(gl.SRC_ALPHA, gl.ONE, gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
  gl.disable(gl.DEPTH_TEST);

  let disposed = false;

  return {
    isContextLost() {
      return disposed || gl!.isContextLost();
    },
    render(params: TorusWebGLRenderParams): boolean {
      if (disposed || gl!.isContextLost()) return false;
      const targetW = Math.max(1, Math.round(params.width * params.dpr));
      const targetH = Math.max(1, Math.round(params.height * params.dpr));
      if (canvas.width !== targetW || canvas.height !== targetH) {
        canvas.width = targetW;
        canvas.height = targetH;
      }

      gl!.viewport(0, 0, targetW, targetH);
      gl!.clearColor(0, 0, 0, 0);
      gl!.clear(gl!.COLOR_BUFFER_BIT);

      const m = params.camera;
      const turb = params.turbulence ?? 0.72;

      const bindSharedUniforms = (loc: ReturnType<typeof getUniforms>) => {
        gl!.uniform1f(loc.uFlowTime, params.flowTime);
        gl!.uniform1f(loc.uYaw, params.yaw);
        gl!.uniform1f(loc.uMinorRatio, params.minorRatio);
        gl!.uniform1f(loc.uCamDist, params.camDistRatio);
        gl!.uniform1f(loc.uMajorR, params.majorR);
        gl!.uniform1f(loc.uTurb, turb);
        gl!.uniform2f(loc.uOrigin, params.originX, params.originY);
        gl!.uniform2f(loc.uViewport, params.width, params.height);
        gl!.uniform3f(loc.uCamRow0, m.m00, m.m01, m.m02);
        gl!.uniform3f(loc.uCamRow1, m.m10, m.m11, m.m12);
        gl!.uniform3f(loc.uCamRow2, m.m20, m.m21, m.m22);
      };

      gl!.useProgram(lineProg);
      bindSharedUniforms(lineLoc);

      if (lineLoc.aSeed >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, lineSeedBuf);
        gl!.enableVertexAttribArray(lineLoc.aSeed);
        gl!.vertexAttribPointer(lineLoc.aSeed, 4, gl!.FLOAT, false, 0, 0);
      }
      if (lineLoc.aMeta >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, lineMetaBuf);
        gl!.enableVertexAttribArray(lineLoc.aMeta);
        gl!.vertexAttribPointer(lineLoc.aMeta, 4, gl!.FLOAT, false, 0, 0);
      }

      gl!.drawArrays(gl!.LINES, 0, lineVertCount);

      gl!.useProgram(pointProg);
      bindSharedUniforms(ptLoc);
      gl!.uniform1f(ptLoc.uDpr, params.dpr);

      if (ptLoc.aSeed >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, ptSeedBuf);
        gl!.enableVertexAttribArray(ptLoc.aSeed);
        gl!.vertexAttribPointer(ptLoc.aSeed, 4, gl!.FLOAT, false, 0, 0);
      }
      if (ptLoc.aMeta >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, ptMetaBuf);
        gl!.enableVertexAttribArray(ptLoc.aMeta);
        gl!.vertexAttribPointer(ptLoc.aMeta, 4, gl!.FLOAT, false, 0, 0);
      }

      gl!.drawArrays(gl!.POINTS, 0, POINT_COUNT);
      return true;
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      if (gl!.isContextLost()) return;
      gl!.bindBuffer(gl!.ARRAY_BUFFER, null);
      gl!.useProgram(null);
      gl!.deleteBuffer(lineSeedBuf);
      gl!.deleteBuffer(lineMetaBuf);
      gl!.deleteBuffer(ptSeedBuf);
      gl!.deleteBuffer(ptMetaBuf);
      gl!.deleteProgram(lineProg);
      gl!.deleteProgram(pointProg);
    },
  };
}
