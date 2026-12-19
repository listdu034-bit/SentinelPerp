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

const STEPS_PER_STRAND = 20;

const STRAND_VS = `
  precision highp float;
  attribute vec3 aPosA;
  attribute vec3 aPosB;
  attribute vec4 aNormU; // xyz = normal at this vertex's endpoint, w = strandU0
  attribute vec4 aMeta;  // x = tone, y = signed ring (<0 flags far-side hole veil strand), z = end (0 or 1), w = side (-1 or +1)

  uniform float uCosYaw;
  uniform float uSinYaw;
  uniform float uCamDist;
  uniform float uMajorR;
  uniform float uMinorRatio;
  uniform float uDpr;
  uniform vec2 uOrigin;
  uniform vec2 uViewport;
  uniform vec3 uCamRow0;
  uniform vec3 uCamRow1;
  uniform vec3 uCamRow2;
  uniform float uHighlightU;
  uniform float uHighlightHalfWidth;

  varying float vFacing;
  varying float vDepth;
  varying float vSmoothDepth;
  varying float vTone;
  varying float vRing;
  varying float vIsVeil;
  varying float vLeftBias;
  varying float vLight;
  varying float vHighlight;
  varying float vCross;
  varying float vHalfW;
  varying float vPad;

  vec3 spinZ(vec3 p) {
    return vec3(
      p.x * uCosYaw - p.y * uSinYaw,
      p.x * uSinYaw + p.y * uCosYaw,
      p.z
    );
  }

  vec3 applyCamera(vec3 p) {
    return vec3(dot(uCamRow0, p), dot(uCamRow1, p), dot(uCamRow2, p));
  }

  void main() {
    vec3 rpA = applyCamera(spinZ(aPosA));
    vec3 rpB = applyCamera(spinZ(aPosB));
    vec3 rn  = applyCamera(spinZ(aNormU.xyz));

    float scA = (uCamDist / max(0.6, uCamDist - rpA.z)) * uMajorR;
    float scB = (uCamDist / max(0.6, uCamDist - rpB.z)) * uMajorR;
    vec2 pA = vec2(uOrigin.x + rpA.x * scA, uOrigin.y - rpA.y * scA);
    vec2 pB = vec2(uOrigin.x + rpB.x * scB, uOrigin.y - rpB.y * scB);

    float endFlag = aMeta.z;
    float side = aMeta.w;
    vec2 p = mix(pA, pB, endFlag);
    vec3 rp = mix(rpA, rpB, endFlag);

    float maxExt = 1.0 + uMinorRatio;
    float depth = clamp((rp.z + maxExt) / (2.0 * maxExt), 0.0, 1.0);
    float smoothD = depth * depth * (3.0 - 2.0 * depth);

    float isHi = 0.0;
    if (uHighlightU >= -1.0 && uHighlightHalfWidth > 0.0) {
      float rawD = abs(aNormU.w - uHighlightU);
      float dU = min(rawD, 6.2831853 - rawD);
      isHi = step(dU, uHighlightHalfWidth);
    }

    // Per-vertex perspective width ramp: 0.6 px far -> 1.2 px near (CSS px, immune to gl.lineWidth clamp).
    float cssWidth = 0.6 + 0.6 * smoothD;
    if (isHi > 0.5) {
      cssWidth = max(cssWidth, 1.15);
    }
    float halfW = cssWidth * 0.5;
    float pad = 0.55 / max(1.0, uDpr);

    vec2 seg = pB - pA;
    float segLen = max(0.001, length(seg));
    vec2 perp = vec2(-seg.y, seg.x) / segLen;
    vec2 screenPos = p + perp * (side * (halfW + pad));

    float ndcX = (screenPos.x / max(1.0, uViewport.x)) * 2.0 - 1.0;
    float ndcY = 1.0 - (screenPos.y / max(1.0, uViewport.y)) * 2.0;
    gl_Position = vec4(ndcX, ndcY, 0.0, 1.0);

    vDepth = depth;
    vSmoothDepth = smoothD;
    vFacing = rn.z;
    vTone = aMeta.x;
    vRing = abs(aMeta.y);
    vIsVeil = step(aMeta.y, 0.0);
    vHighlight = isHi;
    vCross = side * (halfW + pad);
    vHalfW = halfW;
    vPad = pad;

    vLeftBias = clamp((-rp.x / maxExt) * 0.42 + 0.64, 0.25, 1.0);
    vec3 lightDir = normalize(vec3(-0.55, 0.24, 0.80));
    vLight = clamp(dot(normalize(rn), lightDir), 0.0, 1.0);
  }
`;

const STRAND_FS = `
  precision mediump float;
  uniform float uPass; // 0 = far strands, 1 = near strands, 2 = highlighted pink bundle

  varying float vFacing;
  varying float vDepth;
  varying float vSmoothDepth;
  varying float vTone;
  varying float vRing;
  varying float vIsVeil;
  varying float vLeftBias;
  varying float vLight;
  varying float vHighlight;
  varying float vCross;
  varying float vHalfW;
  varying float vPad;

  void main() {
    float edgeAA = 1.0 - smoothstep(max(0.0, vHalfW - 0.12), vHalfW + vPad, abs(vCross));
    if (edgeAA <= 0.01) discard;

    // Gentle pinch guard so converging strands form silky folds without blowing out into a white blob.
    float pinchGuard = mix(0.42, 1.0, smoothstep(0.16, 0.90, vRing));
    // Inner-throat factor: 1.0 inside the open throat, 0.0 on the outer body.
    float throatFill = 1.0 - smoothstep(0.16, 0.55, vRing);

    if (uPass < 0.5) {
      // Far side: subtle ~0.05 on outer body; inner-throat & depth-gated veil strands visible through the open hole at ~0.18-0.22 alpha.
      if (vHighlight > 0.5) discard;
      if (vIsVeil > 0.5 && vRing < 0.72) {
        // Depth-gated (not normal-facing-gated) so the concave far inner throat shines softly through the opening.
        float backDepthW = 1.0 - smoothstep(0.42, 0.56, vDepth);
        if (backDepthW <= 0.01) discard;
        vec3 veilCol = vec3(0.80, 0.79, 0.94);
        float veilAlpha = (0.18 + 0.04 * vTone) * backDepthW * edgeAA;
        gl_FragColor = vec4(veilCol, veilAlpha);
        return;
      }
      float farWeight = 1.0 - smoothstep(-0.18, 0.14, vFacing);
      if (farWeight <= 0.01) discard;
      vec3 backCol = mix(vec3(0.72, 0.71, 0.88), vec3(0.80, 0.79, 0.94), throatFill);
      float outerBackAlpha = (0.032 + 0.034 * vSmoothDepth) * pinchGuard;
      float throatBackAlpha = 0.18 + 0.04 * vTone;
      float alpha = mix(outerBackAlpha, throatBackAlpha, throatFill) * farWeight * edgeAA;
      gl_FragColor = vec4(backCol, alpha);
      return;
    }

    if (uPass < 1.5) {
      // Near side: smooth ~8px alpha ramp across the throat edge (no razor-sharp silhouette cutout)
      if (vHighlight > 0.5) discard;
      if (vIsVeil > 0.5 && vRing < 0.72) discard;
      float frontWeight = smoothstep(-0.18, 0.22, vFacing);
      if (frontWeight <= 0.01) discard;
      float rim = pow(clamp(1.0 - abs(vFacing), 0.0, 1.0), 1.55);
      float hairWeight = mix(0.42, 1.15, pow(vTone, 1.4));
      float depthRamp = 0.05 + 0.35 * vSmoothDepth;
      float volume = (0.42 + 0.36 * vDepth + 0.22 * vLight) * vLeftBias;

      vec3 deepLavender = vec3(0.68, 0.67, 0.86);
      vec3 paleLavender = vec3(0.851, 0.839, 0.961); // #d9d6f5
      vec3 rimWhite     = vec3(0.96, 0.96, 1.0);
      vec3 col = mix(deepLavender, paleLavender, clamp(volume, 0.0, 1.0));
      col = mix(col, rimWhite, rim * vLeftBias * 0.45);

      float rawAlpha = (depthRamp * (0.45 + 0.75 * volume) + 0.07 * rim * vLeftBias) * hairWeight * pinchGuard;
      gl_FragColor = vec4(col, clamp(rawAlpha, 0.04, 0.40) * frontWeight * edgeAA);
      return;
    }

    // Highlighted coin helical strand bundle (~30 strands in accent pink #ff4f9a)
    if (vHighlight < 0.5) discard;
    vec3 pink = vec3(1.0, 0.310, 0.604); // #ff4f9a
    float hiWeight = mix(0.24, 1.0, smoothstep(-0.18, 0.20, vFacing));
    float alpha = 0.58 * mix(0.65, 1.0, pinchGuard) * hiWeight * edgeAA;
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

// 2 triangles (6 vertices) per ribbon segment: (endFlag, side)
const QUAD_CORNERS: ReadonlyArray<[number, number]> = [
  [0, -1],
  [0, 1],
  [1, 1],
  [0, -1],
  [1, 1],
  [1, -1],
];

export function createTorusWebGLRenderer(canvas: HTMLCanvasElement): TorusWebGLRenderer | null {
  let gl: WebGLRenderingContext | null = null;
  try {
    gl = canvas.getContext('webgl', {
      alpha: true,
      antialias: true,
      premultipliedAlpha: true,
      preserveDrawingBuffer: true,
    });
  } catch {
    return null;
  }
  if (!gl) return null;

  const prog = linkProgram(gl, STRAND_VS, STRAND_FS);
  if (!prog) return null;

  // Build static helical horn-torus ribbon geometry ONCE into GPU buffers (seam tucked on dim back at -pi/2).
  const strands = generateHornStrands(TORUS_STRAND_COUNT);
  const vertCount = strands.length * STEPS_PER_STRAND * 6;
  const posAData = new Float32Array(vertCount * 3);
  const posBData = new Float32Array(vertCount * 3);
  const normUData = new Float32Array(vertCount * 4);
  const metaData = new Float32Array(vertCount * 4);

  const vStart = -Math.PI * 0.5;
  let pPtr = 0;
  let nPtr = 0;
  for (let s = 0; s < strands.length; s++) {
    const strand = strands[s];
    let prev = evalHornStrandPoint(strand, vStart, TORUS_MINOR_RATIO);
    for (let i = 1; i <= STEPS_PER_STRAND; i++) {
      const v = vStart + (i / STEPS_PER_STRAND) * Math.PI * 2;
      const curr = evalHornStrandPoint(strand, v, TORUS_MINOR_RATIO);

      for (let c = 0; c < 6; c++) {
        const [endFlag, side] = QUAD_CORNERS[c];
        const pt = endFlag === 0 ? prev : curr;

        posAData[pPtr] = prev.x;
        posAData[pPtr + 1] = prev.y;
        posAData[pPtr + 2] = prev.z;

        posBData[pPtr] = curr.x;
        posBData[pPtr + 1] = curr.y;
        posBData[pPtr + 2] = curr.z;
        pPtr += 3;

        normUData[nPtr] = pt.nx;
        normUData[nPtr + 1] = pt.ny;
        normUData[nPtr + 2] = pt.nz;
        normUData[nPtr + 3] = strand.u0;

        metaData[nPtr] = strand.tone;
        metaData[nPtr + 1] = strand.throatLoft > 0 ? -pt.ring : pt.ring;
        metaData[nPtr + 2] = endFlag;
        metaData[nPtr + 3] = side;
        nPtr += 4;
      }

      prev = curr;
    }
  }

  const posABuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, posABuf);
  gl.bufferData(gl.ARRAY_BUFFER, posAData, gl.STATIC_DRAW);

  const posBBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, posBBuf);
  gl.bufferData(gl.ARRAY_BUFFER, posBData, gl.STATIC_DRAW);

  const normUBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, normUBuf);
  gl.bufferData(gl.ARRAY_BUFFER, normUData, gl.STATIC_DRAW);

  const metaBuf = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, metaBuf);
  gl.bufferData(gl.ARRAY_BUFFER, metaData, gl.STATIC_DRAW);

  const loc = {
    aPosA: gl.getAttribLocation(prog, 'aPosA'),
    aPosB: gl.getAttribLocation(prog, 'aPosB'),
    aNormU: gl.getAttribLocation(prog, 'aNormU'),
    aMeta: gl.getAttribLocation(prog, 'aMeta'),
    uCosYaw: gl.getUniformLocation(prog, 'uCosYaw'),
    uSinYaw: gl.getUniformLocation(prog, 'uSinYaw'),
    uCamDist: gl.getUniformLocation(prog, 'uCamDist'),
    uMajorR: gl.getUniformLocation(prog, 'uMajorR'),
    uMinorRatio: gl.getUniformLocation(prog, 'uMinorRatio'),
    uDpr: gl.getUniformLocation(prog, 'uDpr'),
    uOrigin: gl.getUniformLocation(prog, 'uOrigin'),
    uViewport: gl.getUniformLocation(prog, 'uViewport'),
    uCamRow0: gl.getUniformLocation(prog, 'uCamRow0'),
    uCamRow1: gl.getUniformLocation(prog, 'uCamRow1'),
    uCamRow2: gl.getUniformLocation(prog, 'uCamRow2'),
    uHighlightU: gl.getUniformLocation(prog, 'uHighlightU'),
    uHighlightHalfWidth: gl.getUniformLocation(prog, 'uHighlightHalfWidth'),
    uPass: gl.getUniformLocation(prog, 'uPass'),
  };

  // Normal alpha blending (crisp individual depth-ramped hair ribbons, no additive glow mush).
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
      // Lock CSS size to exact logical size so the browser never stretches X vs Y non-uniformly.
      canvas.style.width = `${params.width}px`;
      canvas.style.height = `${params.height}px`;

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
      gl!.uniform1f(loc.uDpr, params.dpr);
      gl!.uniform2f(loc.uOrigin, params.originX, params.originY);
      gl!.uniform2f(loc.uViewport, params.width, params.height);
      gl!.uniform3f(loc.uCamRow0, m.m00, m.m01, m.m02);
      gl!.uniform3f(loc.uCamRow1, m.m10, m.m11, m.m12);
      gl!.uniform3f(loc.uCamRow2, m.m20, m.m21, m.m22);
      gl!.uniform1f(loc.uHighlightU, hiU);
      gl!.uniform1f(loc.uHighlightHalfWidth, hiW);

      if (loc.aPosA >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, posABuf);
        gl!.enableVertexAttribArray(loc.aPosA);
        gl!.vertexAttribPointer(loc.aPosA, 3, gl!.FLOAT, false, 0, 0);
      }
      if (loc.aPosB >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, posBBuf);
        gl!.enableVertexAttribArray(loc.aPosB);
        gl!.vertexAttribPointer(loc.aPosB, 3, gl!.FLOAT, false, 0, 0);
      }
      if (loc.aNormU >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, normUBuf);
        gl!.enableVertexAttribArray(loc.aNormU);
        gl!.vertexAttribPointer(loc.aNormU, 4, gl!.FLOAT, false, 0, 0);
      }
      if (loc.aMeta >= 0) {
        gl!.bindBuffer(gl!.ARRAY_BUFFER, metaBuf);
        gl!.enableVertexAttribArray(loc.aMeta);
        gl!.vertexAttribPointer(loc.aMeta, 4, gl!.FLOAT, false, 0, 0);
      }

      // Pass 0: far-side strands (~0.05 alpha, ~0.6 px width)
      gl!.uniform1f(loc.uPass, 0.0);
      gl!.drawArrays(gl!.TRIANGLES, 0, vertCount);

      // Pass 1: near-side depth-ramped helical strands (up to ~0.40 alpha, 1.2 px width)
      gl!.uniform1f(loc.uPass, 1.0);
      gl!.drawArrays(gl!.TRIANGLES, 0, vertCount);

      // Pass 2: highlighted ~30-strand helical bundle in accent pink #ff4f9a
      if (hiU >= -1.0 && hiW > 0) {
        gl!.uniform1f(loc.uPass, 2.0);
        gl!.drawArrays(gl!.TRIANGLES, 0, vertCount);
      }
      return true;
    },
    dispose() {
      if (disposed) return;
      disposed = true;
      if (gl!.isContextLost()) return;
      gl!.bindBuffer(gl!.ARRAY_BUFFER, null);
      gl!.useProgram(null);
      gl!.deleteBuffer(posABuf);
      gl!.deleteBuffer(posBBuf);
      gl!.deleteBuffer(normUBuf);
      gl!.deleteBuffer(metaBuf);
      gl!.deleteProgram(prog);
    },
  };
}
