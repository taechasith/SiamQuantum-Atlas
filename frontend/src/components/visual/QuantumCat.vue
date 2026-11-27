<script setup lang="ts">
import { ref, onMounted, onUnmounted } from 'vue'

const props = withDefaults(
  defineProps<{
    height?: number | string
  }>(),
  {
    height: '100%',
  }
)

const containerRef = ref<HTMLDivElement | null>(null)

let renderer: any = null
let scene: any = null
let camera: any = null
let mixer: any = null
let root: any = null
let pmrem: any = null
let envTexture: any = null
let animId: number | null = null
let resizeObserver: ResizeObserver | null = null
let disposed = false
let fitRadius = 0
let fitHeight = 0
let headBone: any = null
let earBoneL: any = null
let earBoneR: any = null
let tailBone1: any = null
let tailBone2: any = null
let pointerEuler: any = null
let pointerQuat: any = null
let earOffset: any = null
let tailOffset: any = null
let parallaxX = 0
let parallaxY = 0
let targetX = 0
let targetY = 0

const MODEL_URL = `${import.meta.env.BASE_URL}models/cat.glb`
const BASE_YAW = -0.35

function clamp(value: number, min: number, max: number) {
  return Math.min(max, Math.max(min, value))
}

function onPointerMove(event: PointerEvent) {
  const wrap = containerRef.value
  if (!wrap) return
  const rect = wrap.getBoundingClientRect()
  const px = (event.clientX - rect.left) / Math.max(rect.width, 1) - 0.5
  const py = (event.clientY - rect.top) / Math.max(rect.height, 1) - 0.5
  targetX = clamp(px, -0.5, 0.5) * 0.4
  targetY = clamp(py, -0.5, 0.5) * 0.1
}

function layout() {
  const wrap = containerRef.value
  if (!wrap || !renderer || !camera) return

  const W = wrap.clientWidth
  const H = wrap.clientHeight
  if (!W || !H) return

  renderer.setSize(W, H, false)
  camera.aspect = W / H
  camera.updateProjectionMatrix()

  if (fitRadius > 0) {
    const vFov = (camera.fov * Math.PI) / 180
    const hFov = 2 * Math.atan(Math.tan(vFov / 2) * camera.aspect)
    const distV = fitRadius / Math.sin(vFov / 2)
    const distH = fitRadius / Math.sin(hFov / 2)
    const dist = Math.max(distV, distH) * 1.05
    camera.position.set(0, fitHeight * 0.66, dist)
    camera.lookAt(0, fitHeight * 0.48, 0)
  }
}

async function initCat() {
  const wrap = containerRef.value
  if (!wrap) return

  const THREE = await import('three')
  const { GLTFLoader } = await import('three/examples/jsm/loaders/GLTFLoader.js')
  const { RoomEnvironment } = await import('three/examples/jsm/environments/RoomEnvironment.js')
  if (disposed || !containerRef.value) return

  const W = wrap.clientWidth || 420
  const H = wrap.clientHeight || 420

  scene = new THREE.Scene()
  camera = new THREE.PerspectiveCamera(30, W / H, 0.01, 50)
  camera.position.set(0, 0.3, 1.4)
  camera.lookAt(0, 0.22, 0)

  renderer = new THREE.WebGLRenderer({
    antialias: true,
    alpha: true,
    powerPreference: 'high-performance',
  })
  renderer.setSize(W, H, false)
  renderer.setPixelRatio(Math.min(window.devicePixelRatio, 2))
  renderer.domElement.style.width = '100%'
  renderer.domElement.style.height = '100%'
  renderer.domElement.style.display = 'block'
  renderer.domElement.style.opacity = '0'
  renderer.domElement.style.transition = 'opacity 600ms ease'
  renderer.outputColorSpace = THREE.SRGBColorSpace
  renderer.toneMapping = THREE.ACESFilmicToneMapping
  renderer.toneMappingExposure = 1.06
  renderer.shadowMap.enabled = true
  renderer.shadowMap.type = THREE.PCFSoftShadowMap
  wrap.appendChild(renderer.domElement)

  pmrem = new THREE.PMREMGenerator(renderer)
  envTexture = pmrem.fromScene(new RoomEnvironment(), 0.04).texture
  scene.environment = envTexture
  scene.environmentIntensity = 0.4

  const hemi = new THREE.HemisphereLight(0xdff6ff, 0x0a1a2a, 0.55)
  hemi.position.set(0, 3, 0)
  scene.add(hemi)

  const keyLight = new THREE.DirectionalLight(0xffffff, 2.3)
  keyLight.position.set(1.8, 2.8, 2.4)
  keyLight.castShadow = true
  keyLight.shadow.mapSize.set(1024, 1024)
  keyLight.shadow.camera.near = 0.1
  keyLight.shadow.camera.far = 6
  keyLight.shadow.camera.left = -0.6
  keyLight.shadow.camera.right = 0.6
  keyLight.shadow.camera.top = 0.8
  keyLight.shadow.camera.bottom = -0.3
  keyLight.shadow.bias = -0.0006
  scene.add(keyLight)

  const fillLight = new THREE.DirectionalLight(0x8fd5ec, 0.8)
  fillLight.position.set(-2.4, 1.2, 1.4)
  scene.add(fillLight)

  const rimLight = new THREE.DirectionalLight(0xff6a3d, 1.0)
  rimLight.position.set(1.2, 1.6, -2.2)
  scene.add(rimLight)

  const loader = new GLTFLoader()
  let gltf: any
  try {
    gltf = await loader.loadAsync(MODEL_URL)
  } catch {
    return
  }
  if (disposed) return

  const model = gltf.scene
  model.traverse((child: any) => {
    if (child.name === 'cat_LOD1') {
      child.visible = false
    }
    if (child.isMesh || child.isSkinnedMesh) {
      child.frustumCulled = false
      child.castShadow = true
      child.receiveShadow = true
      if (child.material) {
        const source = child.material
        const hasVertexColors = !!child.geometry?.getAttribute?.('color')
        const material = new THREE.MeshPhysicalMaterial({
          map: hasVertexColors ? null : source.map,
          normalMap: hasVertexColors ? null : source.normalMap,
          roughnessMap: hasVertexColors ? null : source.roughnessMap,
          vertexColors: hasVertexColors,
          color: source.color ? source.color.clone() : new THREE.Color(0xffffff),
          roughness: hasVertexColors ? 0.82 : 0.87,
          metalness: 0,
          specularIntensity: 0.2,
          sheen: 0.5,
          sheenColor: new THREE.Color('#ffe6c9'),
          sheenRoughness: 0.85,
          envMapIntensity: 0.45,
        })
        if (material.map) {
          material.map.anisotropy = renderer.capabilities.getMaxAnisotropy()
        }
        material.onBeforeCompile = (shader: any) => {
          shader.uniforms.uYMin = { value: 0 }
          shader.uniforms.uYMax = { value: 0.6 }
          shader.uniforms.uRimColor = { value: new THREE.Color('#e8f3ff') }
          shader.vertexShader = shader.vertexShader
            .replace(
              '#include <common>',
              '#include <common>\nvarying float vWorldY;\nvarying vec3 vFurPos;'
            )
            .replace(
              '#include <project_vertex>',
              '#include <project_vertex>\nvWorldY = (modelMatrix * vec4(transformed, 1.0)).y;\nvFurPos = position;'
            )
          shader.fragmentShader = shader.fragmentShader
            .replace(
              '#include <common>',
              `#include <common>
              varying float vWorldY;
              varying vec3 vFurPos;
              uniform float uYMin;
              uniform float uYMax;
              uniform vec3 uRimColor;
              float catHash(vec3 p) {
                p = fract(p * 0.3183099 + vec3(0.1, 0.2, 0.3));
                p *= 17.0;
                return fract(p.x * p.y * p.z * (p.x + p.y + p.z));
              }
              float catNoise(vec3 x) {
                vec3 i = floor(x);
                vec3 f = fract(x);
                f = f * f * (3.0 - 2.0 * f);
                return mix(
                  mix(mix(catHash(i), catHash(i + vec3(1.0, 0.0, 0.0)), f.x),
                      mix(catHash(i + vec3(0.0, 1.0, 0.0)), catHash(i + vec3(1.0, 1.0, 0.0)), f.x), f.y),
                  mix(mix(catHash(i + vec3(0.0, 0.0, 1.0)), catHash(i + vec3(1.0, 0.0, 1.0)), f.x),
                      mix(catHash(i + vec3(0.0, 1.0, 1.0)), catHash(i + vec3(1.0, 1.0, 1.0)), f.x), f.y),
                  f.z);
              }`
            )
            .replace(
              '#include <color_fragment>',
              `#include <color_fragment>
              float h = clamp((vWorldY - uYMin) / max(uYMax - uYMin, 0.0001), 0.0, 1.0);
              float furFine = catNoise(vFurPos * 170.0);
              float furCoarse = catNoise(vFurPos * 58.0);
              float fur = furFine * 0.55 + furCoarse * 0.45;
              diffuseColor.rgb *= mix(vec3(0.94, 0.95, 0.98), vec3(1.04, 1.02, 0.99), smoothstep(0.08, 0.92, h));
              diffuseColor.rgb *= 0.952 + 0.096 * fur;`
            )
            .replace(
              '#include <roughnessmap_fragment>',
              `#include <roughnessmap_fragment>
              roughnessFactor *= 0.94 + 0.1 * fur;`
            )
            .replace(
              '#include <opaque_fragment>',
              `#include <opaque_fragment>
              float rim = pow(1.0 - abs(dot(normalize(vViewPosition), normal)), 3.2);
              gl_FragColor.rgb += uRimColor * rim * (0.26 + 0.3 * furFine);`
            )
        }
        material.customProgramCacheKey = () => 'cat-fur-v2'
        child.material = material
      }
    }
  })

  const box = new THREE.Box3().setFromObject(model)
  const size = new THREE.Vector3()
  const center = new THREE.Vector3()
  box.getSize(size)
  box.getCenter(center)

  model.position.x -= center.x
  model.position.z -= center.z
  model.position.y -= box.min.y

  // update the shader gradient range to the model's actual height
  model.traverse((child: any) => {
    if (child.material?.onBeforeCompile) {
      const oldCompile = child.material.onBeforeCompile
      child.material.onBeforeCompile = (shader: any) => {
        oldCompile(shader)
        shader.uniforms.uYMin.value = box.min.y
        shader.uniforms.uYMax.value = box.max.y
      }
    }
  })

  root = new THREE.Group()
  root.rotation.y = BASE_YAW
  root.add(model)
  scene.add(root)

  fitRadius = size.length() * 0.5
  fitHeight = size.y

  // soft contact shadow + real shadow receiver
  const shadowCanvas = document.createElement('canvas')
  shadowCanvas.width = 256
  shadowCanvas.height = 256
  const ctx = shadowCanvas.getContext('2d')!
  const gradient = ctx.createRadialGradient(128, 128, 8, 128, 128, 124)
  gradient.addColorStop(0, 'rgba(0, 0, 0, 0.3)')
  gradient.addColorStop(0.55, 'rgba(0, 0, 0, 0.1)')
  gradient.addColorStop(1, 'rgba(0, 0, 0, 0)')
  ctx.fillStyle = gradient
  ctx.fillRect(0, 0, 256, 256)

  const shadowTexture = new THREE.CanvasTexture(shadowCanvas)
  shadowTexture.colorSpace = THREE.SRGBColorSpace
  const shadowMaterial = new THREE.MeshBasicMaterial({
    map: shadowTexture,
    transparent: true,
    depthWrite: false,
  })
  const contactShadow = new THREE.Mesh(
    new THREE.PlaneGeometry(size.x * 2.2, size.z * 1.2),
    shadowMaterial
  )
  contactShadow.rotation.x = -Math.PI / 2
  contactShadow.position.y = 0.001
  scene.add(contactShadow)

  if (gltf.animations && gltf.animations.length) {
    mixer = new THREE.AnimationMixer(model)
    const idle =
      gltf.animations.find((clip: any) => String(clip.name).toLowerCase() === 'idle') ??
      gltf.animations[0]
    const action = mixer.clipAction(idle)
    action.setLoop(THREE.LoopRepeat)
    action.play()
  }

  headBone = model.getObjectByName('Head') ?? null
  earBoneL = model.getObjectByName('Ear_L') ?? null
  earBoneR = model.getObjectByName('Ear_R') ?? null
  tailBone1 = model.getObjectByName('Tail_1') ?? null
  tailBone2 = model.getObjectByName('Tail_2') ?? null
  pointerEuler = new THREE.Euler()
  pointerQuat = new THREE.Quaternion()
  earOffset = new THREE.Quaternion()
  tailOffset = new THREE.Quaternion()

  layout()
  window.addEventListener('pointermove', onPointerMove, { passive: true })
  resizeObserver = new ResizeObserver(() => layout())
  resizeObserver.observe(wrap)

  const clock = new THREE.Clock()

  const animate = () => {
    if (disposed) return
    animId = requestAnimationFrame(animate)

    const dt = Math.min(clock.getDelta(), 0.05)
    const t = clock.elapsedTime

    if (mixer) mixer.update(dt)

    if (root) {
      parallaxX += (targetX - parallaxX) * 0.05
      parallaxY += (targetY - parallaxY) * 0.05

      const entrance = Math.min(1, t / 0.9)
      const inv = entrance - 1
      const entranceEase = 1 + 2.70158 * inv * inv * inv + 1.70158 * inv * inv
      const scaleBase = 0.88 + 0.12 * entranceEase

      const breath = Math.sin(t * 1.9) * 0.62 + Math.sin(t * 1.17 + 0.9) * 0.38
      const squashY = 1 + breath * 0.0055
      const squashXZ = 1 - breath * 0.0028

      root.rotation.y = BASE_YAW + parallaxX * 0.22 + Math.sin(t * 0.28) * 0.012
      root.rotation.x = parallaxY * 0.2
      root.rotation.z = Math.sin(t * 0.35) * 0.01 + parallaxX * 0.03
      root.position.y = Math.sin(t * 0.9) * 0.0012
      root.scale.set(scaleBase * squashXZ, scaleBase * squashY, scaleBase * squashXZ)

      if (headBone && pointerQuat) {
        pointerEuler.set(parallaxY * 0.8, parallaxX * 1.0, -parallaxX * 0.32, 'YXZ')
        pointerQuat.setFromEuler(pointerEuler)
        headBone.quaternion.multiply(pointerQuat)
      }

      if (earBoneL && earBoneR && earOffset) {
        const twitchL = Math.pow(Math.max(0, Math.sin(t * 0.9 + 1.3)), 24)
        const twitchR = Math.pow(Math.max(0, Math.sin(t * 0.73 + 4.1)), 24)
        earOffset.setFromEuler(
          new THREE.Euler(
            Math.sin(t * 2.1) * 0.016 + twitchL * Math.sin(t * 46) * 0.035,
            0,
            Math.sin(t * 2.5) * 0.026 + twitchL * 0.045
          )
        )
        earBoneL.quaternion.multiply(earOffset)
        earOffset.setFromEuler(
          new THREE.Euler(
            Math.sin(t * 2.1 + 0.4) * 0.016 + twitchR * Math.sin(t * 46 + 0.6) * 0.035,
            0,
            -Math.sin(t * 2.5 + 0.4) * 0.026 - twitchR * 0.045
          )
        )
        earBoneR.quaternion.multiply(earOffset)
      }

      if (tailBone1 && tailBone2 && tailOffset) {
        const sway = Math.sin(t * 1.5) * 0.07 + Math.sin(t * 2.6 + 0.7) * 0.022
        tailOffset.setFromEuler(
          new THREE.Euler(Math.sin(t * 1.4) * 0.04, sway * 0.6 + parallaxX * 0.4, Math.cos(t * 1.2) * 0.045)
        )
        tailBone1.quaternion.multiply(tailOffset)
        tailOffset.setFromEuler(
          new THREE.Euler(
            Math.sin(t * 1.4 - 0.5) * 0.06,
            Math.sin(t * 1.5 - 0.7) * 0.11 + Math.sin(t * 2.6 - 0.4) * 0.03 + parallaxX * 0.55,
            Math.cos(t * 1.2 - 0.5) * 0.07
          )
        )
        tailBone2.quaternion.multiply(tailOffset)
      }
    }

    renderer.render(scene, camera)
  }

  animate()
  requestAnimationFrame(() => {
    if (renderer) renderer.domElement.style.opacity = '1'
  })
}

onMounted(() => {
  initCat()
})

onUnmounted(() => {
  disposed = true
  if (animId !== null) cancelAnimationFrame(animId)
  window.removeEventListener('pointermove', onPointerMove)
  resizeObserver?.disconnect()
  mixer?.stopAllAction()

  if (scene) {
    scene.traverse((obj: any) => {
      if (obj.isMesh || obj.isSkinnedMesh) {
        obj.geometry?.dispose?.()
        const materials = Array.isArray(obj.material) ? obj.material : [obj.material]
        for (const material of materials) {
          if (!material) continue
          material.map?.dispose?.()
          material.normalMap?.dispose?.()
          material.roughnessMap?.dispose?.()
          material.metalnessMap?.dispose?.()
          material.aoMap?.dispose?.()
          material.dispose?.()
        }
      }
    })
  }

  envTexture?.dispose?.()
  pmrem?.dispose?.()
  if (renderer?.domElement) renderer.domElement.remove()
  renderer?.dispose?.()
})
</script>

<template>
  <div
    ref="containerRef"
    class="w-full h-full flex items-center justify-center relative select-none"
    :style="{ height: typeof height === 'number' ? `${height}px` : height }"
  />
</template>
