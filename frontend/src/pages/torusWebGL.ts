import {
  evalHornStrandPoint,
  generateHornStrands,
  TORUS_MINOR_RATIO,
  TORUS_STRAND_COUNT,
  type CameraMatrix,
} from './starMapTorus';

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
  camera: CameraMatrix;
  /** Toroidal angle u in [0, 2π) of hovered/selected coin for pink bundle highlight, or null. */
  highlightU?: number | null;
  /** Circular angular half-width covering the ~30 highlighted strands. */
  highlightHalfWidth?: number;
}

export interface TorusWebGLRenderer {
  render: (params: TorusWebGLRenderParams) => boolean;
  isContextLost: () => boolean;
  dispose: () => void;
}

const STEPS_PER_STRAND = 36;

const STRAND_VS = `
  precision highp float;
  attribute vec3 aPos;
  attribute vec3 aNormal;
  attribute vec3 aMeta; // x=strandU0, y=tone, z=ring

  uniform float uCosYaw;
  uniform float uSinYaw;
  uniform float uCamDist;
  uniform float uMajorR;
  uniform float uMinorRatio;
  uniform vec2 uOrigin;
  uniform vec2 uViewport;
  uniform vec3 uCamRow0;
  uniform vec3 uCamRow1;
  uniform vec3 uCamRow2;
  uniform float uHighlightU;
  uniform float uHighlightHalfWidth;

  varying float vFacing;
  varying float vDepth;
  varying float vTone;
  varying float vRing;
  varying float vLeftBias;
  varying float vLight;
  varying float vHighlight;

  vec3 applyCamera(vec3 p) {
    return vec3(dot(uCamRow0, p), dot(uCamRow1, p), dot(uCamRow2, p));
  }

  void main() {
    // Spin static helical horn-torus strand around its ring axis (Z) using uniforms only.
    vec3 sp = vec3(
      aPos.x * uCosYaw - aPos.y * uSinYaw,
      aPos.x * uSinYaw + aPos.y * uCosYaw,
      aPos.z
    );
    vec3 sn = vec3(
      aNormal.x * uCosYaw - aNormal.y * uSinYaw,
      aNormal.x * uSinYaw + aNormal.y * uCosYaw,
      aNormal.z
    );

    vec3 rp = applyCamera(sp);
    vec3 rn = applyCamera(sn);

    float sc = (uCamDist / max(0.6, uCamDist - rp.z)) * uMajorR;
    float sx = uOrigin.x + rp.x * sc;
    float sy = uOrigin.y - rp.y * sc;

    float ndcX = (sx / max(1.0, uViewport.x)) * 2.0 - 1.0;
    float ndcY = 1.0 - (sy / max(1.0, uViewport.y)) * 2.0;
    gl_Position = vec4(ndcX, ndcY, 0.0, 1.0);

    float maxExt = 1.0 + uMinorRatio;
    vDepth = clamp((rp.z + maxExt) / (2.0 * maxExt), 0.0, 1.0);
    vFacing = rn.z;
    vTone = aMeta.y;
    vRing = aMeta.z;

    // 3D volume shading: left bulging dome & left limb catch stronger light, right inner throat recedes softer.
    vLeftBias = clamp((-rp.x / maxExt) * 0.45 + 0.62, 0.22, 1.0);
    vec3 lightDir = normalize(vec3(-0.55, 0.24, 0.80));
    vLight = clamp(dot(normalize(rn), lightDir), 0.0, 1.0);

    float isHi = 0.0;
    if (uHighlightU >= -1.0 && uHighlightHalfWidth > 0.0) {
      float rawD = abs(aMeta.x - uHighlightU);
      float dU = min(rawD, 6.2831853 - rawD);
      isHi = step(dU, uHighlightHalfWidth);
    }
    vHighlight = isHi;
  }
`;

const STRAND_FS = `
  precision mediump float;
  uniform float uPass; // 0 = back strands, 1 = front strands, 2 = highlighted pink bundle

  varying float vFacing;
  varying float vDepth;
  varying float vTone;
  varying float vRing;
  varying float vLeftBias;
  varying float vLight;
  varying float vHighlight;

  void main() {
    // Attenuate individual strand alpha slightly at the dense pinch so strands form silky folds, not a white blob.
    float pinchGuard = mix(0.34, 1.0, smoothstep(0.25, 0.95, vRing));

    if (uPass < 0.5) {
      // Far side: subtle translucent depth (~0.05 alpha)
      if (vHighlight > 0.5 || vFacing > -0.04) discard;
      vec3 backCol = vec3(0.72, 0.71, 0.88);
      float alpha = (0.032 + 0.024 * vDepth) * pinchGuard;
      gl_FragColor = vec4(backCol, alpha);
      return;
    }

    if (uPass < 1.5) {
      // Near side: 3D depth-shaded individual fine hair curves (#d9d6f5), darker background peeking through outer half
      if (vHighlight > 0.5 || vFacing <= -0.04) discard;
      float rim = pow(clamp(1.0 - abs(vFacing), 0.0, 1.0), 1.55);
      // Vary per-strand weight so ~30% read as crisp hero hairs and ~70% as fine delicate hairs
      float hairWeight = mix(0.42, 1.18, pow(vTone, 1.45));
      float volume = (0.32 + 0.42 * vDepth + 0.26 * vLight) * vLeftBias;

      vec3 deepLavender = vec3(0.70, 0.69, 0.88);
      vec3 paleLavender = vec3(0.851, 0.839, 0.961); // #d9d6f5
      vec3 rimWhite     = vec3(0.95, 0.95, 1.0);
      vec3 col = mix(deepLavender, paleLavender, clamp(volume, 0.0, 1.0));
      col = mix(col, rimWhite, rim * vLeftBias * 0.48);

      float rawAlpha = (0.08 + 0.22 * volume + 0.09 * rim * vLeftBias) * hairWeight * pinchGuard;
      gl_FragColor = vec4(col, clamp(rawAlpha, 0.04, 0.35));
      return;
    }

    // Highlighted coin helical strand bundle (~30 strands in accent pink #ff4f9a, alpha ~0.60 front)
    if (vHighlight < 0.5) discard;
    vec3 pink = vec3(1.0, 0.310, 0.604); // #ff4f9a
    float alpha = vFacing > -0.04 ? (0.58 * mix(0.65, 1.0, pinchGuard)) : 0.14;
    gl_FragColor = vec4(pink, alpha);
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

  const prog = linkProgram(gl, STRAND_VS, STRAND_FS);
  if (!prog) return null;

  // Build static helical horn-torus strand geometry ONCE into GPU buffers (seam tucked on dim back at -pi/2).
  const strands = generateHornStrands(TORUS_STRAND_COUNT);
  const vertCount = strands.length * STEPS_PER_STRAND * 2;
  const posData = new Float32Array(vertCount * 3);
  const normData = new Float32Array(vertCount * 3);
  const metaData = new Float32Array(vertCount * 3);

  const vStart = -Math.PI * 0.5;
  let pPtr = 0;
  let mPtr = 0;
  for (let s = 0; s < strands.length; s++) {
    const strand = strands[s];
    let prev = evalHornStrandPoint(strand, vStart, TORUS_MINOR_RATIO);
    for (let i = 1; i <= STEPS_PER_STRAND; i++) {
      const v = vStart + (i / STEPS_PER_STRAND) * Math.PI * 2;
      const curr = evalHornStrandPoint(strand, v, TORUS_MINOR_RATIO);

      posData[pPtr] = prev.x;
      posData[pPtr + 1] = prev.y;
      posData[pPtr + 2] = prev.z;
      normData[pPtr] = prev.nx;
      normData[pPtr + 1] = prev.ny;
      normData[pPtr + 2] = prev.nz;
      pPtr += 3;

      posData[pPtr] = curr.x;
      posData[pPtr + 1] = curr.y;
      posData[pPtr + 2] = curr.z;
      normData[pPtr] = curr.nx;
      normData[pPtr + 1] = curr.ny;
      normData[pPtr + 2] = curr.nz;
      pPtr += 3;

      metaData[mPtr] = strand.u0;
      metaData[mPtr + 1] = strand.tone;
      metaData[mPtr + 2] = prev.ring;
      mPtr += 3;

      metaData[mPtr] = strand.u0;
      metaData[mPtr + 1] = strand.tone;
      metaData[mPtr + 2] = curr.ring;
      mPtr += 3;

      prev = curr;
    }
  }

  const posBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, posBuf);
  gl.bufferData(gl.ARRAY_BUFFER, posData, gl.STATIC_DRAW);

  const normBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, normBuf);
  gl.bufferData(gl.ARRAY_BUFFER, normData, gl.STATIC_DRAW);

  const metaBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, metaBuf);
  gl.bufferData(gl.ARRAY_BUFFER, metaData, gl.STATIC_DRAW);

  const loc = {
    aPos: gl.getAttribLocation(prog, 'aPos'),
    aNormal: gl.getAttribLocation(prog, 'aNormal'),
    aMeta: gl.getAttribLocation(prog, 'aMeta'),
    uCosYaw: gl.getUniformLocation(prog, 'uCosYaw'),
    uSinYaw: gl.getUniformLocation(prog, 'uSinYaw'),
    uCamDist: gl.getUniformLocation(prog, 'uCamDist'),
    uMajorR: gl.getUniformLocation(prog, 'uMajorR'),
    uMinorRatio: gl.getUniformLocation(prog, 'uMinorRatio'),
    uOrigin: gl.getUniformLocation(prog, 'uOrigin'),
    uViewport: gl.getUniformLocation(prog, 'uViewport'),
    uCamRow0: gl.getUniformLocation(prog, 'uCamRow0'),
    uCamRow1: gl.getUniformLocation(prog, 'uCamRow1'),
    uCamRow2: gl.getUniformLocation(prog, 'uCamRow2'),
    uHighlightU: gl.getUniformLocation(prog, 'uHighlightU'),
    uHighlightHalfWidth: gl.getUniformLocation(prog, 'uHighlightHalfWidth'),
    uPass: gl.getUniformLocation(prog, 'uPass'),
  };

  // Normal alpha blending (crisp individual hair arcs, no additive glow mush).
  gl.enable(gl.BLEND);
  gl.blendFuncSeparate(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA, gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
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
      const hiU = params.highlightU != null ? params.highlightU : -10.0;
      const hiW = params.highlightHalfWidth ?? 0;

      gl!.useProgram(prog);
      gl!.uniform1f(loc.uCosYaw, Math.cos(params.yaw));
      gl!.uniform1f(loc.uSinYaw, Math.sin(params.yaw));
      gl!.uniform1f(loc.uCamDist, params.camDistRatio);
      gl!.uniform1f(loc.uMajorR, params.majorR);
      gl!.uniform1f(loc.uMinorRatio, params.minorRatio);
      gl!.uniform2f(loc.uOrigin, params.originX, params.originY);
      gl!.uniform2f(loc.uViewport, params.width, params.height);
      gl!.uniform3f(loc.uCamRow0, m.m00, m.m01, m.m02);
      gl!.uniform3f(loc.uCamRow1, m.m10, m.m11, m.m12);
      gl!.uniform3f(loc.uCamRow2, m.m20, m.m21, m.m22);
      gl!.uniform1f(loc.uHighlightU, hiU);
      gl!.uniform1f(loc.uHighlightHalfWidth, hiW);

      if (loc.aPos >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, posBuf);
        gl!.enableVertexAttribArray(loc.aPos);
        gl!.vertexAttribPointer(loc.aPos, 3, gl!.FLOAT, false, 0, 0);
      }
      if (loc.aNormal >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, normBuf);
        gl!.enableVertexAttribArray(loc.aNormal);
        gl!.vertexAttribPointer(loc.aNormal, 3, gl!.FLOAT, false, 0, 0);
      }
      if (loc.aMeta >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, metaBuf);
        gl!.enableVertexAttribArray(loc.aMeta);
        gl!.vertexAttribPointer(loc.aMeta, 3, gl!.FLOAT, false, 0, 0);
      }

      // Pass 0: far-side strands (~0.05 alpha)
      gl!.uniform1f(loc.uPass, 0.0);
      gl!.drawArrays(gl!.LINES, 0, vertCount);

      // Pass 1: near-side 3D depth-shaded helical strands (#d9d6f5, up to ~0.35 alpha)
      gl!.uniform1f(loc.uPass, 1.0);
      gl!.drawArrays(gl!.LINES, 0, vertCount);

      // Pass 2: highlighted ~30-strand helical bundle in accent pink #ff4f9a
      if (hiU >= -1.0 && hiW > 0) {
        gl!.uniform1f(loc.uPass, 2.0);
        gl!.drawArrays(gl!.LINES, 0, vertCount);
      }
      return true;
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      if (gl!.isContextLost()) return;
      gl!.bindBuffer(gl!.ARRAY_BUFFER, null);
      gl!.useProgram(null);
      gl!.deleteBuffer(posBuf);
      gl!.deleteBuffer(normBuf);
      gl!.deleteBuffer(metaBuf);
      gl!.deleteProgram(prog);
    },
  };
}
