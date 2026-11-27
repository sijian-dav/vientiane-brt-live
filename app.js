const FARE_CONFIG = {
  flatRate: 10000 // ຄ່າໂດຍສານຕະຫຼອດສາຍ
};

const BROADCAST_DURATION_MS = 30 * 60 * 1000;
const GPS_UPDATE_INTERVAL_MS = 5000;
const BUS_MERGE_DISTANCE_METERS = 60;
const BUS_REPORTS_STORAGE_KEY = "brt_active_bus_reports";
const ACTIVE_REPORT_STALE_MS = 15000;

const firebaseConfig = {
  apiKey: "AIzaSyDoIxql2MWuFU_vQQ9IL5fY_UfqXn7pSZ8",
  authDomain: "realtime-database-a3f20.firebaseapp.com",
  databaseURL: "https://realtime-database-a3f20-default-rtdb.asia-southeast1.firebasedatabase.app",
  projectId: "realtime-database-a3f20",
  storageBucket: "realtime-database-a3f20.firebasestorage.app",
  messagingSenderId: "866637145897",
  appId: "1:866637145897:web:7845e011019a621b58f938",
  measurementId: "G-DTGECKZ9EQ"
};

let stationsData = [];
let markersMap = {};
let map;
let userLocationMarker;
let hasUserLocation = false;
let tripCalculationInitialized = false;
let broadcastSession;
let countdownTimer;
let broadcastExpiryTimer;
let broadcastHeartbeatTimer;
let reportExpiryTimer;
let lastPositionUpdate = 0;
let busMarkerImageUrl;
let nextBusMarkerId = 0;
const activeBusMarkers = new Map();
const markerAnimations = new Map();

class BusTrackerService {
  constructor(storageKey) {
    this.storageKey = storageKey;
    this.listeners = new Set();
    this.remoteReports = new Map();
    this.currentReports = new Map();
    this.pendingWrites = new Map();
    this.pendingRemovals = new Set();
    this.inFlight = new Set();
    this.cleanupTimer = null;
    this.retryTimer = null;
    this.connecting = false;
    this.databaseRef = null;
    this.auth = null;
    this.valueListener = null;
    this.firebaseEnabled = false;
    this.hasRemoteSnapshot = false;
    this.config = null;

    window.addEventListener("storage", (event) => {
      if (event.key === this.storageKey) this.notify();
    });
    window.addEventListener("online", () => {
      if (this.firebaseEnabled) {
        this.flushPending();
      } else if (this.config) {
        this.connect(this.config);
      }
    });
    window.addEventListener("offline", () => {
      if (this.firebaseEnabled) {
        this.setSyncStatus("offline", "ອິນເຕີເນັດຂາດ • ເກັບລາຍງານໄວ້ໃນເຄື່ອງ");
      }
    });
  }

  isValidReport(report, now = Date.now()) {
    return report
      && typeof report.id === "string"
      && ["ມຸ່ງໜ້າໄປ ຕະຫຼາດເຊົ້າ", "ມຸ່ງໜ້າໄປ ດົງໂດກ (ມຊ)"].includes(report.direction)
      && Number.isFinite(report.lat)
      && report.lat >= -90 && report.lat <= 90
      && Number.isFinite(report.lng)
      && report.lng >= -180 && report.lng <= 180
      && Number.isFinite(report.startedAt)
      && report.startedAt <= now
      && Number.isFinite(report.expiresAt)
      && report.expiresAt > report.startedAt
      && report.expiresAt <= report.startedAt + BROADCAST_DURATION_MS
      && Number.isFinite(report.updatedAt);
  }

  isActiveReport(report, now = Date.now()) {
    return this.isValidReport(report, now)
      && report.expiresAt > now
      && now - report.updatedAt <= ACTIVE_REPORT_STALE_MS;
  }

  readLocalReports() {
    const raw = localStorage.getItem(this.storageKey);
    if (!raw) return [];

    let reports;
    try {
      reports = JSON.parse(raw);
    } catch {
      throw new Error("ຂໍ້ມູນລາຍງານ GPS ໃນເຄື່ອງນີ້ອ່ານບໍ່ໄດ້");
    }
    if (!Array.isArray(reports)) {
      throw new Error("ຂໍ້ມູນລາຍງານ GPS ໃນເຄື່ອງນີ້ບໍ່ຖືກຕ້ອງ");
    }

    const activeReports = reports.filter((report) => this.isActiveReport(report));
    if (activeReports.length !== reports.length) this.writeLocalReports(activeReports);
    return activeReports;
  }

  writeLocalReports(reports) {
    if (reports.length) {
      localStorage.setItem(this.storageKey, JSON.stringify(reports));
    } else {
      localStorage.removeItem(this.storageKey);
    }
  }

  getActiveReports() {
    const now = Date.now();
    const reports = new Map();
    const cachedReports = this.readLocalReports();

    if (this.firebaseEnabled && this.hasRemoteSnapshot) {
      this.remoteReports.forEach((report, id) => {
        if (report.expiresAt <= now) {
          this.remoteReports.delete(id);
          this.pendingRemovals.add(id);
        } else if (this.isActiveReport(report, now) && !this.pendingRemovals.has(id)) {
          reports.set(id, report);
        } else if (report.ownerUid === this.auth?.currentUser?.uid) {
          this.remoteReports.delete(id);
          this.pendingRemovals.add(id);
        }
      });
      cachedReports.forEach((report) => {
        if (this.isActiveReport(report, now) && !this.pendingRemovals.has(report.id)) {
          reports.set(report.id, report);
        }
      });
    } else {
      cachedReports.forEach((report) => {
        if (!this.pendingRemovals.has(report.id)) reports.set(report.id, report);
      });
    }

    this.currentReports.forEach((report, id) => {
      if (report.expiresAt <= now) {
        this.currentReports.delete(id);
        this.pendingWrites.delete(id);
        if (this.firebaseEnabled) this.pendingRemovals.add(id);
      } else if (this.isActiveReport(report, now) && !this.pendingRemovals.has(id)) {
        reports.set(id, report);
      }
    });
    this.flushPending();
    return Array.from(reports.values());
  }

  publish(report) {
    this.pendingRemovals.delete(report.id);
    this.currentReports.set(report.id, report);
    if (this.firebaseEnabled) this.pendingWrites.set(report.id, report);
    this.writeLocalReports(this.getActiveReports());
    this.notify();
    this.flushPending();
    this.scheduleCleanup();
  }

  remove(reportId) {
    this.currentReports.delete(reportId);
    this.remoteReports.delete(reportId);
    this.pendingWrites.delete(reportId);
    if (this.firebaseEnabled) this.pendingRemovals.add(reportId);
    const cachedReports = this.readLocalReports().filter((report) => report.id !== reportId);
    this.writeLocalReports(cachedReports);
    this.writeLocalReports(this.getActiveReports());
    this.notify();
    this.flushPending();
    this.scheduleCleanup();
  }

  async connect(config) {
    this.config = config;
    if (this.connecting) return;
    const requiredConfig = ["apiKey", "authDomain", "databaseURL", "projectId", "appId"];
    const isConfigured = requiredConfig.every((key) => {
      const value = config[key];
      return typeof value === "string" && value.trim() && !value.includes("YOUR_");
    });
    if (!isConfigured) {
      this.setSyncStatus("local", "Firebase ຍັງບໍ່ໄດ້ຕັ້ງຄ່າ • ໃຊ້ localStorage ໃນເຄື່ອງນີ້");
      return;
    }
    if (!window.firebase) {
      this.setSyncStatus("error", "ໂຫຼດ Firebase SDK ບໍ່ສຳເລັດ • ໃຊ້ localStorage ແທນ");
      return;
    }

    this.connecting = true;
    try {
      const defaultApp = window.firebase.apps.find((app) => app.name === "[DEFAULT]");
      if (!defaultApp) window.firebase.initializeApp(config);
      this.auth = window.firebase.auth();
      if (!this.auth.currentUser) await this.auth.signInAnonymously();

      this.databaseRef = window.firebase.database().ref("live_buses");
      this.firebaseEnabled = true;
      this.setSyncStatus("connecting", "ກຳລັງເຊື່ອມຕໍ່ Firebase...");
      this.valueListener = (snapshot) => this.receiveRemoteReports(snapshot.val());
      this.databaseRef.on("value", this.valueListener, (error) => this.handleFirebaseError(error));
      this.currentReports.forEach((report, id) => this.pendingWrites.set(id, report));
      this.flushPending();
    } catch (error) {
      this.setSyncStatus("error", `Firebase ເຊື່ອມຕໍ່ບໍ່ໄດ້ • ໃຊ້ localStorage ແທນ (${error.message})`);
    } finally {
      this.connecting = false;
    }
  }

  receiveRemoteReports(value) {
    const now = Date.now();
    const reports = new Map();
    if (value && typeof value === "object") {
      Object.entries(value).forEach(([id, report]) => {
        if (report && report.id === id && this.isValidReport(report)) {
          reports.set(id, report);
        } else if (report && Number.isFinite(report.expiresAt) && report.expiresAt <= now) {
          this.pendingRemovals.add(id);
        }
      });
    }
    this.remoteReports = reports;
    this.hasRemoteSnapshot = true;

    try {
      this.writeLocalReports(this.getActiveReports());
    } catch (error) {
      this.setSyncStatus("error", `ບັນທຶກ offline ບໍ່ສຳເລັດ (${error.message})`);
    }
    this.setSyncStatus("connected", "ເຊື່ອມຕໍ່ Firebase ແລ້ວ • ແບ່ງປັນລົດສົດຂ້າມອຸປະກອນ");
    this.notify();
    this.flushPending();
    this.scheduleCleanup();
  }

  scheduleCleanup() {
    window.clearTimeout(this.cleanupTimer);
    if (!this.firebaseEnabled) return;

    const now = Date.now();
    const reports = [...this.remoteReports.values(), ...this.currentReports.values()];
    if (!reports.length) return;
    const nextCleanup = Math.min(...reports.map((report) => {
      const staleAt = report.updatedAt + ACTIVE_REPORT_STALE_MS;
      return staleAt > now ? Math.min(staleAt, report.expiresAt) : report.expiresAt;
    }));
    this.cleanupTimer = window.setTimeout(() => {
      try {
        this.writeLocalReports(this.getActiveReports());
      } catch (error) {
        this.setSyncStatus("error", `ອັບເດດຂໍ້ມູນ offline ບໍ່ສຳເລັດ (${error.message})`);
      }
      this.notify();
      this.scheduleCleanup();
    }, Math.max(1, nextCleanup - now + 1));
  }

  handleFirebaseError(error) {
    this.firebaseEnabled = false;
    if (this.databaseRef && this.valueListener) {
      this.databaseRef.off("value", this.valueListener);
    }
    this.setSyncStatus("error", `Firebase ມີບັນຫາ • ໃຊ້ localStorage ແທນ (${error.message})`);
    this.notify();
  }

  flushPending() {
    if (!this.firebaseEnabled || !this.databaseRef || !this.auth?.currentUser) return;
    if (navigator.onLine === false) return;

    this.pendingRemovals.forEach((id) => {
      if (this.inFlight.has(id)) return;
      this.inFlight.add(id);
      this.databaseRef.child(id).remove().then(() => {
        this.pendingRemovals.delete(id);
        this.inFlight.delete(id);
        this.flushPending();
      }).catch((error) => {
        this.inFlight.delete(id);
        this.setSyncStatus("offline", `ລຶບລາຍງານຈາກ Firebase ບໍ່ສຳເລັດ (${error.message}) • ບັນທຶກໃນເຄື່ອງແລ້ວ`);
        this.scheduleRetry();
      });
    });

    this.pendingWrites.forEach((report, id) => {
      if (this.inFlight.has(id) || this.pendingRemovals.has(id)) return;
      this.inFlight.add(id);
      const remoteReport = {
        ...report,
        ownerUid: this.auth.currentUser.uid,
        updatedAt: window.firebase.database.ServerValue.TIMESTAMP
      };
      this.databaseRef.child(id).set(remoteReport).then(() => {
        if (this.pendingWrites.get(id)?.updatedAt === report.updatedAt) {
          this.pendingWrites.delete(id);
        }
        this.inFlight.delete(id);
        this.flushPending();
      }).catch((error) => {
        this.inFlight.delete(id);
        this.setSyncStatus("offline", `Firebase ສົ່ງລາຍງານບໍ່ສຳເລັດ (${error.message}) • ບັນທຶກໃນເຄື່ອງແລ້ວ`);
        this.scheduleRetry();
      });
    });
  }

  scheduleRetry() {
    if (!this.firebaseEnabled || this.retryTimer) return;
    this.retryTimer = window.setTimeout(() => {
      this.retryTimer = null;
      this.flushPending();
    }, 5000);
  }

  setSyncStatus(state, message) {
    const status = document.getElementById("sync-status");
    if (!status) return;
    status.dataset.state = state;
    status.textContent = message;
  }

  subscribe(listener) {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  notify() {
    this.listeners.forEach((listener) => listener());
  }
}

const busTrackerService = new BusTrackerService(BUS_REPORTS_STORAGE_KEY);

// 1. ຟັງຊັນຄຳນວນ Traffic Multiplier ຕາມຜົນສຳຫຼວດຈິງ
function getTrafficCondition(dateObj = new Date()) {
  const day = dateObj.getDay();
  const isWeekend = (day === 0 || day === 6);
  const currentHour = dateObj.getHours() + (dateObj.getMinutes() / 60);

  if (isWeekend) {
    if (currentHour >= 11.5 && currentHour < 13.5) {
      return { multiplier: 1.08, statusText: "ສັນຈອນປານກາງ (ຊ່ວງສວຍ)", badgeColor: "#f59e0b" };
    }
    if (currentHour >= 16.5 && currentHour < 19.0) {
      return { multiplier: 1.12, statusText: "ສັນຈອນປານກາງ (ຕອນແລງ)", badgeColor: "#f59e0b" };
    }
    return { multiplier: 1.00, statusText: "ທາງໂລ່ງ (ວັນພັກ)", badgeColor: "#10b981" };
  }

  if (currentHour >= 7.0 && currentHour < 9.0) {
    return { multiplier: 1.35, statusText: "ຊົ່ວໂມງເລັ່ງດ່ວນເຊົ້າ", badgeColor: "#ef4444" };
  }
  if (currentHour >= 11.5 && currentHour < 13.5) {
    return { multiplier: 1.15, statusText: "ສັນຈອນປານກາງ (ທ່ຽງ)", badgeColor: "#f59e0b" };
  }
  if (currentHour >= 16.0 && currentHour < 18.5) {
    return { multiplier: 1.35, statusText: "ຊົ່ວໂມງເລັ່ງດ່ວນແລງ", badgeColor: "#ef4444" };
  }
  return { multiplier: 1.08, statusText: "ການສັນຈອນຄ່ອງຕົວ", badgeColor: "#10b981" };
}

// 2. ເລີ່ມຕົ້ນແຜນທີ່ ແລະ ໂຫຼດຂໍ້ມູນສະຖານີ
async function initApp() {
  const traffic = getTrafficCondition();
  const trafficBadge = document.getElementById("traffic-badge");
  trafficBadge.textContent = traffic.statusText;
  trafficBadge.style.backgroundColor = traffic.badgeColor;

  map = L.map("map", { zoomControl: false }).setView([18.000, 102.635], 13);
  L.control.zoom({ position: "topright" }).addTo(map);
  L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
    attribution: "&copy; OpenStreetMap"
  }).addTo(map);
  requestUserLocation();
  busTrackerService.connect(firebaseConfig);

  let json;
  try {
    const response = await fetch("data/stations.json");
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    json = await response.json();
    if (!Array.isArray(json.stations) || json.stations.length !== 19) {
      throw new Error("stations.json must contain all 19 stations");
    }
  } catch (error) {
    document.getElementById("live-status-box").textContent =
      `ໂຫຼດຂໍ້ມູນສະຖານີບໍ່ສຳເລັດ (${error.message})`;
    document.getElementById("checkin-btn").disabled = true;
    console.error("Could not load BRT station data:", error);
    await loadBusMarkerImage();
    busTrackerService.subscribe(renderActiveBusReports);
    renderActiveBusReports();
    return;
  }
  stationsData = json.stations;

  await renderMapStations(stationsData);
  populateDropdowns(stationsData);
  updateTripCalculation();
  await loadBusMarkerImage();
  busTrackerService.subscribe(renderActiveBusReports);
  renderActiveBusReports();
}

// 3. ປັກໝຸດ 19 ສະຖານີ ແລະ ຂີດເສັ້ນທາງຫຼັກເສັ້ນດຽວຕາມຖະໜົນ (ບໍ່ວົນເຂົ້າຮ່ອມ)
async function renderMapStations(stations) {
  stations.forEach((st, idx) => {
    const icon = L.divIcon({
      className: "station-pin",
      html: st.order,
      iconSize: [24, 24],
      iconAnchor: [12, 12]
    });

    const marker = L.marker([st.lat, st.lng], { icon }).addTo(map);
    marker.bindPopup(`
      <strong>${st.order}. ${st.name_lo}</strong><br/>
      <small>ໃກ້: ${st.landmarks.join(", ")}</small>
    `);
    markersMap[idx] = marker;
  });

  // ໃຊ້ສະເພາະຈຸດຕົ້ນທາງ, ຈຸດລ້ຽວສີ່ແຍກ ແລະ ປາຍທາງ ເພື່ອໃຫ້ OSRM ຂີດເສັ້ນຊື່ຍາວເສັ້ນດຽວຕາມຖະໜົນຫຼັກ
  const routeAnchors = [
    stations[0],  // 1. ດົງໂດກ (ມຊ)
    stations[3],  // 4. ສະພັງເມິກ (ກ່ອນລ້ຽວຂວາເຂົ້າຖະໜົນໄກສອນ)
    stations[11], // 12. ສູນ ICTC (ກາງຖະໜົນໄກສອນ)
    stations[16], // 17. ປະຕູໄຊ
    stations[18]  // 19. ຕະຫຼາດເຊົ້າ
  ];

  const coordsQuery = routeAnchors.map(st => `${st.lng},${st.lat}`).join(";");
  const osrmUrl = `https://router.project-osrm.org/route/v1/driving/${coordsQuery}?overview=full&geometries=geojson`;

  try {
    const res = await fetch(osrmUrl);
    const routeData = await res.json();
    if (routeData.routes && routeData.routes.length > 0) {
      const roadCoords = routeData.routes[0].geometry.coordinates.map(c => [c[1], c[0]]);
      L.polyline(roadCoords, { color: "#D97706", weight: 6, opacity: 0.9 }).addTo(map);
      return;
    }
  } catch (err) {
    console.warn("ບໍ່ສາມາດໂຫຼດເສັ້ນທາງ OSRM ໄດ້:", err);
  }

  const fallbackLatLngs = stations.map(st => [st.lat, st.lng]);
  L.polyline(fallbackLatLngs, { color: "#D97706", weight: 6, opacity: 0.9 }).addTo(map);
}

// 4. ຕື່ມລາຍຊື່ສະຖານີໃສ່ຊ່ອງເລືອກຕົ້ນທາງ-ປາຍທາງ
function populateDropdowns(stations) {
  const startSelect = document.getElementById("start-station");
  const endSelect = document.getElementById("end-station");

  stations.forEach((st, index) => {
    const label = `${st.order}. ${st.name_lo} (${st.landmarks[0]})`;
    startSelect.add(new Option(label, index));
    endSelect.add(new Option(label, index));
  });

  startSelect.value = 0;
  endSelect.value = stations.length - 1;

  startSelect.addEventListener("change", updateTripCalculation);
  endSelect.addEventListener("change", updateTripCalculation);

  document.getElementById("swap-btn").addEventListener("click", () => {
    const temp = startSelect.value;
    startSelect.value = endSelect.value;
    endSelect.value = temp;
    updateTripCalculation();
  });

  document.getElementById("nearest-station-btn").addEventListener("click", findNearestStation);
}

function findNearestStation() {
  if (!navigator.geolocation) {
    alert("ອຸປະກອນຂອງທ່ານບໍ່ຮອງຮັບ GPS");
    return;
  }

  navigator.geolocation.getCurrentPosition(
    (position) => {
      const { latitude, longitude } = position.coords;
      const toRadians = (degrees) => degrees * Math.PI / 180;
      const distances = stationsData.map((station, index) => {
        const latDistance = toRadians(station.lat - latitude);
        const lngDistance = toRadians(station.lng - longitude);
        const haversine = Math.sin(latDistance / 2) ** 2
          + Math.cos(toRadians(latitude)) * Math.cos(toRadians(station.lat))
          * Math.sin(lngDistance / 2) ** 2;
        return { index, distance: 6371 * 2 * Math.atan2(Math.sqrt(haversine), Math.sqrt(1 - haversine)) };
      });

      const nearestStation = distances.reduce((nearest, current) =>
        current.distance < nearest.distance ? current : nearest
      );
      document.getElementById("start-station").value = nearestStation.index;
      updateTripCalculation();
    },
    () => alert("ບໍ່ສາມາດຫາຕຳແໜ່ງ GPS ໄດ້ ກະລຸນາອະນຸຍາດການໃຊ້ຕຳແໜ່ງ")
  );
}

// 5. ຄຳນວນເວລາ, ຈຳນວນປ້າຍ, ຄ່າໂດຍສານ ແລະ ປ່ຽນສີໝຸດ
function updateTripCalculation() {
  const startIdx = parseInt(document.getElementById("start-station").value);
  const endIdx = parseInt(document.getElementById("end-station").value);

  const stA = stationsData[startIdx];
  const stB = stationsData[endIdx];

  Object.keys(markersMap).forEach((key) => {
    const idx = parseInt(key);
    const el = markersMap[idx].getElement();
    if (!el) return;
    el.classList.remove("pin-start", "pin-end");
    if (idx === startIdx) el.classList.add("pin-start");
    if (idx === endIdx) el.classList.add("pin-end");
  });

  const stops = Math.abs(stB.order - stA.order);
  const baseMinutes = Math.abs(stB.minutes_from_start - stA.minutes_from_start);
  const traffic = getTrafficCondition();
  const estMinutes = Math.round(baseMinutes * traffic.multiplier);

  document.getElementById("est-time").textContent = stops === 0 ? "0 ນາທີ" : `~${estMinutes} ນາທີ`;
  document.getElementById("stop-count").textContent = `${stops} ສະຖານີ`;
  document.getElementById("est-fare").textContent = stops === 0 ? "0 ກີບ" : `${FARE_CONFIG.flatRate.toLocaleString()} ກີບ`;
  document.getElementById("landmark-hint").textContent = `📍 ຈຸດສຳຄັນໃກ້ປາຍທາງ: ${stB.landmarks.join(" • ")}`;

  if (!hasUserLocation || tripCalculationInitialized) {
    map.panTo([stA.lat, stA.lng]);
  }
  tripCalculationInitialized = true;
  renderActiveBusReports();
}

function fallbackBusMarkerImage() {
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 110">
    <path d="M50 4C24 4 6 22 6 47c0 26 24 48 44 59 20-11 44-33 44-59C94 22 76 4 50 4Z" fill="#facc15" stroke="#18181b" stroke-width="5"/>
    <rect x="25" y="24" width="50" height="43" rx="10" fill="#fff" stroke="#18181b" stroke-width="4"/>
    <path d="M31 31h38v17H31z" fill="#334155"/><path d="M31 52h38v9H31z" fill="#facc15"/>
    <path d="M43 52v9m14-9v9" stroke="#18181b" stroke-width="3"/><circle cx="37" cy="68" r="5" fill="#18181b"/><circle cx="63" cy="68" r="5" fill="#18181b"/>
    <text x="50" y="44" text-anchor="middle" fill="#fff" font-family="sans-serif" font-size="8" font-weight="700">BRT</text>
  </svg>`;
  return `data:image/svg+xml;charset=UTF-8,${encodeURIComponent(svg)}`;
}

async function loadBusMarkerImage() {
  const sources = ["assets/bus-live.png", "bus-live.png"];
  for (const source of sources) {
    const image = new Image();
    const loaded = await new Promise((resolve) => {
      image.onload = () => resolve(true);
      image.onerror = () => resolve(false);
      image.src = source;
    });
    if (!loaded) continue;

    try {
      const canvas = document.createElement("canvas");
      canvas.width = image.naturalWidth;
      canvas.height = image.naturalHeight;
      const context = canvas.getContext("2d", { willReadFrequently: true });
      if (!context) throw new Error("Canvas 2D context is unavailable");
      context.drawImage(image, 0, 0);

      const imageData = context.getImageData(0, 0, canvas.width, canvas.height);
      const { data } = imageData;
      const width = canvas.width;
      const height = canvas.height;
      const seen = new Uint8Array(width * height);
      const queue = new Int32Array(width * height);
      let queueEnd = 0;
      const enqueueNearWhite = (index) => {
        if (seen[index]) return;
        seen[index] = 1;
        const pixelOffset = index * 4;
        if (data[pixelOffset + 3] > 0
          && data[pixelOffset] > 240
          && data[pixelOffset + 1] > 240
          && data[pixelOffset + 2] > 240) {
          data[pixelOffset + 3] = 0;
          queue[queueEnd++] = index;
        }
      };

      for (let x = 0; x < width; x += 1) {
        enqueueNearWhite(x);
        enqueueNearWhite((height - 1) * width + x);
      }
      for (let y = 0; y < height; y += 1) {
        enqueueNearWhite(y * width);
        enqueueNearWhite(y * width + width - 1);
      }
      for (let queueStart = 0; queueStart < queueEnd; queueStart += 1) {
        const index = queue[queueStart];
        const x = index % width;
        const y = Math.floor(index / width);
        if (x > 0) enqueueNearWhite(index - 1);
        if (x + 1 < width) enqueueNearWhite(index + 1);
        if (y > 0) enqueueNearWhite(index - width);
        if (y + 1 < height) enqueueNearWhite(index + width);
      }

      context.putImageData(imageData, 0, 0);
      busMarkerImageUrl = canvas.toDataURL("image/png");
      return;
    } catch (error) {
      console.warn(`Could not process ${source} as a transparent marker:`, error);
    }
  }
  busMarkerImageUrl = fallbackBusMarkerImage();
}

function showGpsBanner(show) {
  document.getElementById("gps-banner").hidden = !show;
}

function requestUserLocation() {
  const banner = document.getElementById("gps-banner");
  const connectButton = document.getElementById("connect-gps-btn");
  if (!navigator.geolocation) {
    showGpsBanner(true);
    return;
  }

  if (connectButton) connectButton.disabled = true;
  navigator.geolocation.getCurrentPosition(
    (position) => {
      const { latitude, longitude } = position.coords;
      hasUserLocation = true;
      if (userLocationMarker) {
        userLocationMarker.setLatLng([latitude, longitude]);
      } else {
        userLocationMarker = L.circleMarker([latitude, longitude], {
          radius: 8,
          color: "#ffffff",
          weight: 3,
          fillColor: "#2563eb",
          fillOpacity: 1
        }).addTo(map);
        userLocationMarker.bindTooltip("📍 ຕຳແໜ່ງຂອງທ່ານ");
      }
      map.setView([latitude, longitude], Math.max(map.getZoom(), 14));
      showGpsBanner(false);
      if (connectButton) connectButton.disabled = false;
    },
    () => {
      showGpsBanner(true);
      if (connectButton) connectButton.disabled = false;
    },
    { enableHighAccuracy: true, timeout: 15000, maximumAge: 60000 }
  );
  if (banner) banner.setAttribute("aria-live", "polite");
}

function distanceMeters(first, second) {
  const toRadians = (degrees) => degrees * Math.PI / 180;
  const latDistance = toRadians(second.lat - first.lat);
  const lngDistance = toRadians(second.lng - first.lng);
  const haversine = Math.sin(latDistance / 2) ** 2
    + Math.cos(toRadians(first.lat)) * Math.cos(toRadians(second.lat))
    * Math.sin(lngDistance / 2) ** 2;
  return 6371000 * 2 * Math.atan2(Math.sqrt(haversine), Math.sqrt(1 - haversine));
}

function groupBusReports(reports) {
  const groups = [];
  reports.filter((report) =>
    Number.isFinite(report.lat) && Number.isFinite(report.lng)
  ).forEach((report) => {
    let group = groups.find((candidate) =>
      candidate.direction === report.direction
      && distanceMeters(candidate.center, report) <= BUS_MERGE_DISTANCE_METERS
    );
    if (!group) {
      group = { direction: report.direction, reports: [], center: report };
      groups.push(group);
    }
    group.reports.push(report);
    group.center = {
      lat: group.reports.reduce((sum, item) => sum + item.lat, 0) / group.reports.length,
      lng: group.reports.reduce((sum, item) => sum + item.lng, 0) / group.reports.length
    };
  });
  return groups;
}

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (character) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    "\"": "&quot;",
    "'": "&#39;"
  })[character]);
}

function createBusMarkerIcon(group) {
  const direction = escapeHtml(group.direction);
  const riderCount = group.reports.length;
  const title = escapeHtml(`🚌 ລົດ BRT (${direction}; ມີຜູ້ໂດຍສານແຈ້ງ ${riderCount} ຄົນ)`);
  return L.divIcon({
    className: "bus-live-icon",
    html: `<div class="bus-live-marker" title="${title}">
      <span class="bus-live-direction">${direction}</span>
      <img src="${busMarkerImageUrl || fallbackBusMarkerImage()}" alt="ລົດ BRT ສົດ" />
      <span class="bus-live-riders">👥 ${riderCount} ຄົນຢູ່ເທິງລົດ</span>
    </div>`,
    iconSize: [100, 100],
    iconAnchor: [50, 72]
  });
}

function animateBusMarker(marker, destination, markerId) {
  const previousFrame = markerAnimations.get(markerId);
  if (previousFrame) cancelAnimationFrame(previousFrame);

  const start = marker.getLatLng();
  const startedAt = performance.now();
  const animate = (now) => {
    const progress = Math.min((now - startedAt) / 1000, 1);
    const lat = start.lat + (destination.lat - start.lat) * progress;
    const lng = start.lng + (destination.lng - start.lng) * progress;
    marker.setLatLng([lat, lng]);
    if (progress < 1) {
      markerAnimations.set(markerId, requestAnimationFrame(animate));
    } else {
      markerAnimations.delete(markerId);
    }
  };
  markerAnimations.set(markerId, requestAnimationFrame(animate));
}

function renderActiveBusReports() {
  if (!map) return;
  const statusBox = document.getElementById("live-status-box");
  let reports;
  try {
    reports = busTrackerService.getActiveReports();
  } catch (error) {
    statusBox.textContent = error.message;
    return;
  }

  window.clearTimeout(reportExpiryTimer);
  if (reports.length) {
    const nextExpiry = Math.min(...reports.flatMap((report) => [
      report.expiresAt,
      report.updatedAt + ACTIVE_REPORT_STALE_MS
    ]));
    reportExpiryTimer = window.setTimeout(
      renderActiveBusReports,
      Math.max(1, nextExpiry - Date.now() + 1)
    );
  }

  const groups = groupBusReports(reports);
  const availableMarkers = new Set(activeBusMarkers.keys());
  groups.forEach((group) => {
    const reportIds = new Set(group.reports.map((report) => report.id));
    let selectedId;
    let overlap = 0;
    availableMarkers.forEach((markerId) => {
      const existing = activeBusMarkers.get(markerId);
      if (existing.direction !== group.direction) return;
      const sharedReports = existing.reportIds.filter((id) => reportIds.has(id)).length;
      if (sharedReports > overlap) {
        selectedId = markerId;
        overlap = sharedReports;
      }
    });

    const position = group.center;
    if (selectedId) {
      availableMarkers.delete(selectedId);
      const existing = activeBusMarkers.get(selectedId);
      existing.marker.setIcon(createBusMarkerIcon(group));
      existing.marker.setTooltipContent(
        `🚌 ລົດ BRT (${group.direction}; ມີຜູ້ໂດຍສານແຈ້ງ ${group.reports.length} ຄົນ)`
      );
      existing.reportIds = Array.from(reportIds);
      existing.direction = group.direction;
      animateBusMarker(existing.marker, position, selectedId);
      return;
    }

    const markerId = `bus-${nextBusMarkerId++}`;
    const marker = L.marker([position.lat, position.lng], {
      icon: createBusMarkerIcon(group),
      zIndexOffset: 1000
    }).addTo(map);
    marker.bindTooltip(
      `🚌 ລົດ BRT (${group.direction}; ມີຜູ້ໂດຍສານແຈ້ງ ${group.reports.length} ຄົນ)`
    );
    activeBusMarkers.set(markerId, {
      marker,
      reportIds: Array.from(reportIds),
      direction: group.direction
    });
  });

  availableMarkers.forEach((markerId) => {
    const existing = activeBusMarkers.get(markerId);
    map.removeLayer(existing.marker);
    const frame = markerAnimations.get(markerId);
    if (frame) cancelAnimationFrame(frame);
    markerAnimations.delete(markerId);
    activeBusMarkers.delete(markerId);
  });

  if (broadcastSession) {
    updateBroadcastCountdown();
  } else if (reports.length) {
    statusBox.textContent = `🚌 ມີລາຍງານລົດ BRT ສົດ ${groups.length} ຄັນ ແລະ ຜູ້ໂດຍສານ ${reports.length} ຄົນ`;
  } else {
    statusBox.textContent = "ຍັງບໍ່ມີລົດແຈ້ງຕຳແໜ່ງສົດ";
  }
}

function formatRemainingTime(milliseconds) {
  const seconds = Math.max(0, Math.ceil(milliseconds / 1000));
  const minutes = Math.floor(seconds / 60);
  return `${String(minutes).padStart(2, "0")}:${String(seconds % 60).padStart(2, "0")}`;
}

function updateBroadcastCountdown() {
  if (!broadcastSession) return;
  const remaining = broadcastSession.expiresAt - Date.now();
  if (remaining <= 0) {
    stopBusBroadcast("expired");
    return;
  }

  const time = formatRemainingTime(remaining);
  document.getElementById("checkin-btn").textContent =
    `🟢 ກຳລັງແຊຣ໌ຕຳແໜ່ງລົດສົດ (ເຫຼືອເວລາ ${time} ນາທີ)`;
  document.getElementById("live-status-box").textContent =
    `🟢 ກຳລັງແຊຣ໌ GPS • ເຫຼືອເວລາ ${time} ນາທີ`;
}

function startBusBroadcast() {
  if (broadcastSession) return;
  if (!navigator.geolocation) {
    document.getElementById("live-status-box").textContent =
      "ອຸປະກອນຂອງທ່ານບໍ່ຮອງຮັບ GPS";
    return;
  }

  const startIndex = Number.parseInt(document.getElementById("start-station").value, 10);
  const endIndex = Number.parseInt(document.getElementById("end-station").value, 10);
  if (!Number.isInteger(startIndex) || !Number.isInteger(endIndex)
    || !stationsData[startIndex] || !stationsData[endIndex]) {
    document.getElementById("live-status-box").textContent =
      "ກະລຸນາລໍຖ້າໃຫ້ລະບົບໂຫຼດສະຖານີກ່ອນ";
    return;
  }
  if (startIndex === endIndex) {
    document.getElementById("live-status-box").textContent =
      "ກະລຸນາເລືອກສະຖານີປາຍທາງກ່ອນແຈ້ງຕຳແໜ່ງລົດ";
    return;
  }

  const startedAt = Date.now();
  const direction = endIndex > startIndex
    ? "ມຸ່ງໜ້າໄປ ຕະຫຼາດເຊົ້າ"
    : "ມຸ່ງໜ້າໄປ ດົງໂດກ (ມຊ)";
  const reportId = window.crypto && typeof window.crypto.randomUUID === "function"
    ? window.crypto.randomUUID()
    : `${startedAt}-${Math.random().toString(36).slice(2)}`;
  broadcastSession = {
    reportId,
    direction,
    startedAt,
    expiresAt: startedAt + BROADCAST_DURATION_MS,
    latestPosition: null,
    watchId: null
  };
  lastPositionUpdate = 0;
  document.getElementById("checkin-btn").disabled = true;
  document.getElementById("stop-checkin-btn").hidden = false;
  updateBroadcastCountdown();
  countdownTimer = window.setInterval(updateBroadcastCountdown, 1000);
  broadcastExpiryTimer = window.setTimeout(
    () => stopBusBroadcast("expired"),
    BROADCAST_DURATION_MS
  );
  broadcastHeartbeatTimer = window.setInterval(publishCurrentBusPosition, 1000);

  try {
    broadcastSession.watchId = navigator.geolocation.watchPosition(
      (position) => {
        if (!broadcastSession || Date.now() >= broadcastSession.expiresAt) {
          stopBusBroadcast("expired");
          return;
        }

        const { latitude, longitude } = position.coords;
        broadcastSession.latestPosition = { latitude, longitude };
        publishCurrentBusPosition();
      },
      (error) => {
        stopBusBroadcast("error", error.message || "GPS ບໍ່ສາມາດຕິດຕາມໄດ້");
      },
      { enableHighAccuracy: true, maximumAge: 0, timeout: 15000 }
    );
  } catch (error) {
    stopBusBroadcast("error", error.message);
  }
}

function publishCurrentBusPosition() {
  if (!broadcastSession || !broadcastSession.latestPosition) return;
  const now = Date.now();
  if (now >= broadcastSession.expiresAt) {
    stopBusBroadcast("expired");
    return;
  }
  if (now - lastPositionUpdate < GPS_UPDATE_INTERVAL_MS) return;

  lastPositionUpdate = now;
  hasUserLocation = true;
  const { latitude, longitude } = broadcastSession.latestPosition;
  if (userLocationMarker) {
    userLocationMarker.setLatLng([latitude, longitude]);
  } else {
    userLocationMarker = L.circleMarker([latitude, longitude], {
      radius: 8,
      color: "#ffffff",
      weight: 3,
      fillColor: "#2563eb",
      fillOpacity: 1
    }).addTo(map);
  }

  try {
    busTrackerService.publish({
      id: broadcastSession.reportId,
      direction: broadcastSession.direction,
      lat: latitude,
      lng: longitude,
      startedAt: broadcastSession.startedAt,
      expiresAt: broadcastSession.expiresAt,
      updatedAt: now
    });
  } catch (error) {
    stopBusBroadcast("error", error.message);
  }
}

function stopBusBroadcast(reason, detail) {
  if (!broadcastSession) return;
  const session = broadcastSession;
  broadcastSession = null;
  window.clearInterval(countdownTimer);
  window.clearInterval(broadcastHeartbeatTimer);
  window.clearTimeout(broadcastExpiryTimer);
  if (session.watchId !== null) {
    navigator.geolocation.clearWatch(session.watchId);
  }

  try {
    busTrackerService.remove(session.reportId);
  } catch (error) {
    detail = detail || error.message;
  }
  document.getElementById("checkin-btn").textContent =
    "🚌 ແຈ້ງຕຳແໜ່ງ: ຂ້ອຍຢູ່ເທິງລົດ BRT ຄັນນີ້";
  document.getElementById("checkin-btn").disabled = false;
  document.getElementById("stop-checkin-btn").hidden = true;
  if (reason === "expired") {
    document.getElementById("live-status-box").textContent =
      "ປິດການແຊຣ໌ຕຳແໜ່ງ GPS ອັດຕະໂນມັດແລ້ວ (ຄົບ 30 ນາທີ)";
  } else if (reason === "error") {
    document.getElementById("live-status-box").textContent =
      `ຢຸດການແຊຣ໌ຕຳແໜ່ງ: ${detail || "ເກີດຂໍ້ຜິດພາດ GPS"}`;
  } else {
    renderActiveBusReports();
    document.getElementById("live-status-box").textContent = "ຢຸດແຊຣ໌ຕຳແໜ່ງ GPS ແລ້ວ";
  }
}

document.getElementById("checkin-btn").addEventListener("click", startBusBroadcast);
document.getElementById("stop-checkin-btn").addEventListener("click", () =>
  stopBusBroadcast("manual")
);
document.getElementById("connect-gps-btn").addEventListener("click", requestUserLocation);

const firebaseDatabaseScript = document.getElementById("firebase-database-sdk");
if (firebaseDatabaseScript) {
  firebaseDatabaseScript.addEventListener("load", () => busTrackerService.connect(firebaseConfig));
}

initApp();