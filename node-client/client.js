const express = require('express');
const axios = require('axios');
const { exec, execSync, readFileSync, existsSync } = require('fs');
const os = require('os');
const crypto = require('crypto');
const http = require('http');
const https = require('https');
const process = require('process');

const app = express();
app.use(express.json({ limit: '5mb' }));

const GATEWAY_URL = process.env.GATEWAY_URL || 'http://localhost:5000';
const CLIENT_PORT = parseInt(process.env.CLIENT_PORT) || 3000;
const CLIENT_HOST = process.env.CLIENT_HOST || '0.0.0.0';
const MAX_QUEUE_SIZE = parseInt(process.env.MAX_QUEUE_SIZE) || 20;
const REQUEST_TIMEOUT = parseInt(process.env.REQUEST_TIMEOUT) || 45000;
const MAX_CONCURRENT = 1;

const BATTERY_MONITOR_INTERVAL = 10000;
const CRITICAL_TEMP_THRESHOLD = 48;
const HIGH_TEMP_THRESHOLD = 45;
const SAFE_TEMP_THRESHOLD = 38;

function generateClientId() {
  try {
    const hostname = os.hostname();
    const hash = crypto.createHash('md5').update(hostname).digest('hex').slice(0, 8);
    return `phone-${hash}`;
  } catch (e) {
    return `phone-${Math.random().toString(36).slice(2, 10)}`;
  }
}

const CLIENT_ID = process.env.CLIENT_ID || generateClientId();

const httpAgent = new http.Agent({
  keepAlive: true,
  maxSockets: 10,
  keepAliveMsecs: 30000
});

const httpsAgent = new https.Agent({
  keepAlive: true,
  maxSockets: 10,
  keepAliveMsecs: 30000,
  rejectUnauthorized: false
});

const axiosInstance = axios.create({
  httpAgent,
  httpsAgent,
  timeout: REQUEST_TIMEOUT,
  maxRedirects: 5
});

class BatteryMonitor {
  constructor() {
    this.temperature = 0;
    this.level = 0;
    this.status = 'unknown';
    this.voltage = 0;
    this.current = 0;
    this.isCharging = false;
    this.isCoolingDown = false;
    this.cooldownUntil = 0;
    this.lastCheck = 0;
    this.history = [];
  }

  async readBatteryInfo() {
    const now = Date.now();
    if (now - this.lastCheck < 2000) {
      return {
        temperature: this.temperature,
        level: this.level,
        status: this.status,
        isCharging: this.isCharging,
        voltage: this.voltage,
        current: this.current
      };
    }

    try {
      let temp = 0;
      let level = 0;
      let status = 'unknown';
      let isCharging = false;
      let voltage = 0;
      let current = 0;

      if (existsSync('/sys/class/power_supply/battery/temp')) {
        try {
          const tempRaw = parseInt(readFileSync('/sys/class/power_supply/battery/temp', 'utf8').trim());
          temp = tempRaw / 10;
        } catch (e) {}
      }

      if (existsSync('/sys/class/power_supply/battery/capacity')) {
        try {
          level = parseInt(readFileSync('/sys/class/power_supply/battery/capacity', 'utf8').trim());
        } catch (e) {}
      }

      if (existsSync('/sys/class/power_supply/battery/status')) {
        try {
          status = readFileSync('/sys/class/power_supply/battery/status', 'utf8').trim();
          isCharging = status === 'Charging' || status === 'Full';
        } catch (e) {}
      }

      if (existsSync('/sys/class/power_supply/battery/voltage_now')) {
        try {
          const voltageRaw = parseInt(readFileSync('/sys/class/power_supply/battery/voltage_now', 'utf8').trim());
          voltage = voltageRaw / 1000000;
        } catch (e) {}
      }

      if (existsSync('/sys/class/power_supply/battery/current_now')) {
        try {
          const currentRaw = parseInt(readFileSync('/sys/class/power_supply/battery/current_now', 'utf8').trim());
          current = currentRaw / 1000;
        } catch (e) {}
      }

      if (temp === 0) {
        try {
          const result = await this.executeCommand('su -c "dumpsys battery"', 3000);
          const lines = result.stdout.split('\n');
          for (const line of lines) {
            if (line.includes('temperature:')) {
              temp = parseInt(line.split(':')[1].trim()) / 10;
            } else if (line.includes('level:')) {
              level = parseInt(line.split(':')[1].trim());
            } else if (line.includes('status:')) {
              status = line.split(':')[1].trim();
              isCharging = status.toLowerCase().includes('chargin') || status.toLowerCase().includes('full');
            } else if (line.includes('voltage:')) {
              voltage = parseInt(line.split(':')[1].trim()) / 1000;
            }
          }
        } catch (e) {}
      }

      this.temperature = temp || this.temperature;
      this.level = level || this.level;
      this.status = status || this.status;
      this.isCharging = isCharging;
      this.voltage = voltage || this.voltage;
      this.current = current || this.current;
      this.lastCheck = now;

      this.history.push({
        time: now,
        temp: this.temperature,
        level: this.level,
        charging: this.isCharging
      });

      if (this.history.length > 60) {
        this.history.shift();
      }

    } catch (e) {
      console.warn('Failed to read battery info:', e.message);
    }

    return {
      temperature: this.temperature,
      level: this.level,
      status: this.status,
      isCharging: this.isCharging,
      voltage: this.voltage,
      current: this.current,
      isCooling: this.isCoolingDown,
      cooldown_remaining: Math.max(0, this.cooldownUntil - Date.now())
    };
  }

  async executeCommand(cmd, timeout = 5000) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error('Command timeout'));
      }, timeout);

      exec(cmd, { timeout: timeout - 500 }, (error, stdout, stderr) => {
        clearTimeout(timer);
        if (error) {
          reject(error);
          return;
        }
        resolve({ stdout, stderr });
      });
    });
  }

  isOverheated() {
    return this.temperature >= HIGH_TEMP_THRESHOLD;
  }

  isCriticalOverheat() {
    return this.temperature >= CRITICAL_TEMP_THRESHOLD;
  }

  isBatteryOvercharged() {
    return this.level >= 100 && this.isCharging && this.current > 0;
  }

  shouldCooldown() {
    if (this.isCoolingDown) {
      return Date.now() < this.cooldownUntil;
    }
    return this.isOverheated() || this.isBatteryOvercharged();
  }

  startCooldown(durationMs = 120000) {
    this.isCoolingDown = true;
    this.cooldownUntil = Date.now() + durationMs;
    console.log(`⚠️  Battery overheat protection activated, cooling for ${durationMs / 1000}s`);
    console.log(`   Current: ${this.temperature.toFixed(1)}°C, Target: <${SAFE_TEMP_THRESHOLD}°C`);
  }

  async checkCooldownComplete() {
    if (!this.isCoolingDown) return true;

    if (this.temperature < SAFE_TEMP_THRESHOLD || Date.now() >= this.cooldownUntil) {
      if (this.temperature < SAFE_TEMP_THRESHOLD) {
        console.log(`✅ Temperature safe (${this.temperature.toFixed(1)}°C), resuming operations`);
      } else {
        console.log(`⏰ Cooldown timeout reached, resuming (current: ${this.temperature.toFixed(1)}°C)`);
      }
      this.isCoolingDown = false;
      this.cooldownUntil = 0;
      return true;
    }

    return false;
  }

  getTrend() {
    if (this.history.length < 5) return 'stable';

    const recent = this.history.slice(-5);
    const temps = recent.map(h => h.temp);
    const avgFirst = (temps[0] + temps[1]) / 2;
    const avgLast = (temps[temps.length - 1] + temps[temps.length - 2]) / 2;

    if (avgLast - avgFirst > 2) return 'rising';
    if (avgFirst - avgLast > 2) return 'falling';
    return 'stable';
  }

  getStatusSummary() {
    return {
      temperature: this.temperature.toFixed(1),
      level: this.level,
      status: this.status,
      charging: this.isCharging,
      overheated: this.isOverheated(),
      cooling: this.isCoolingDown,
      trend: this.getTrend(),
      voltage: this.voltage.toFixed(2),
      current: this.current.toFixed(0)
    };
  }
}

const batteryMonitor = new BatteryMonitor();

class RequestQueue {
  constructor(maxConcurrent, maxSize) {
    this.queue = [];
    this.maxConcurrent = maxConcurrent;
    this.maxSize = maxSize;
    this.active = 0;
    this.airplaneModeLock = false;
    this.lastAirplaneToggle = 0;
    this.AIRPLANE_COOLDOWN = 15000;
    this.batteryCheckInterval = 10000;
    this.lastBatteryReport = 0;
  }

  enqueue(task) {
    if (batteryMonitor.shouldCooldown()) {
      return {
        success: false,
        reason: 'battery_cooling',
        temperature: batteryMonitor.temperature
      };
    }

    if (this.queue.length >= this.maxSize) {
      return { success: false, reason: 'queue_full' };
    }

    this.queue.push(task);
    this.process();
    return { success: true };
  }

  async process() {
    while (this.active < this.maxConcurrent && this.queue.length > 0) {
      if (batteryMonitor.shouldCooldown()) {
        await batteryMonitor.checkCooldownComplete();
        if (batteryMonitor.isCoolingDown) {
          break;
        }
      }

      const task = this.queue.shift();
      this.active++;
      this.executeTask(task).finally(() => {
        this.active--;
        setImmediate(() => this.process());
      });
    }
  }

  async executeTask(task) {
    const { request, resolve, reject, timeout } = task;
    let timeoutId;

    const timeoutPromise = new Promise((_, rej) => {
      timeoutId = setTimeout(() => {
        rej(new Error('Request timeout'));
      }, timeout);
    });

    try {
      const batteryOk = await this.checkBatteryBeforeRequest();
      if (!batteryOk.ok) {
        throw new Error(`Battery protection: ${batteryOk.reason}`);
      }

      const result = await Promise.race([
        this.handleRequest(request),
        timeoutPromise
      ]);
      clearTimeout(timeoutId);
      resolve(result);
    } catch (error) {
      clearTimeout(timeoutId);
      reject(error);
    }
  }

  async checkBatteryBeforeRequest() {
    const batteryInfo = await batteryMonitor.readBatteryInfo();

    if (batteryMonitor.isCriticalOverheat()) {
      batteryMonitor.startCooldown(180000);
      return { ok: false, reason: `Critical temperature ${batteryInfo.temperature.toFixed(1)}°C` };
    }

    if (batteryMonitor.isOverheated()) {
      const trend = batteryMonitor.getTrend();
      if (trend === 'rising') {
        batteryMonitor.startCooldown(120000);
        return { ok: false, reason: `Temperature rising ${batteryInfo.temperature.toFixed(1)}°C` };
      }
    }

    if (batteryMonitor.isBatteryOvercharged()) {
      console.warn(`⚠️ Battery at 100% but still charging (${batteryInfo.current}mA), monitor for overheat`);
    }

    return { ok: true };
  }

  async handleRequest(requestData) {
    if (requestData.refreshIP) {
      await this.safeToggleAirplaneMode();
    }

    return await this.makeProxyRequest(requestData);
  }

  async safeToggleAirplaneMode() {
    const now = Date.now();
    if (this.airplaneModeLock) {
      console.log('Airplane mode locked, skipping...');
      return false;
    }

    if (now - this.lastAirplaneToggle < this.AIRPLANE_COOLDOWN) {
      console.log('Airplane mode cooldown active, skipping...');
      return false;
    }

    if (batteryMonitor.isOverheated()) {
      console.log('Skipping airplane toggle due to high battery temperature');
      return false;
    }

    this.airplaneModeLock = true;
    try {
      const result = await toggleAirplaneMode();
      this.lastAirplaneToggle = Date.now();
      return result;
    } finally {
      this.airplaneModeLock = false;
    }
  }

  async makeProxyRequest(requestData) {
    const { method, url, headers, body } = requestData;

    const config = {
      method: method || 'GET',
      url: url,
      headers: headers || {},
      validateStatus: () => true,
      responseType: 'text'
    };

    if (body && (method === 'POST' || method === 'PUT' || method === 'PATCH')) {
      try {
        config.data = typeof body === 'string' ? JSON.parse(body) : body;
      } catch {
        config.data = body;
      }
    }

    const response = await axiosInstance(config);

    const responseHeaders = {};
    for (const [key, value] of Object.entries(response.headers)) {
      responseHeaders[key] = String(value).substring(0, 1000);
    }

    return {
      statusCode: response.status,
      headers: responseHeaders,
      body: typeof response.data === 'string'
        ? response.data.substring(0, 10 * 1024 * 1024)
        : JSON.stringify(response.data).substring(0, 10 * 1024 * 1024)
    };
  }

  getStats() {
    return {
      queue_size: this.queue.length,
      active: this.active,
      max_size: this.maxSize,
      max_concurrent: this.maxConcurrent
    };
  }
}

const requestQueue = new RequestQueue(MAX_CONCURRENT, MAX_QUEUE_SIZE);

async function toggleAirplaneMode() {
  console.log('Toggling airplane mode...');
  const toggleStart = Date.now();

  try {
    try {
      await batteryMonitor.executeCommand('su -c "settings put global airplane_mode_on 1"', 3000);
      await batteryMonitor.executeCommand('su -c "am broadcast -a android.intent.action.AIRPLANE_MODE --ez state true"', 3000);
      console.log('Airplane mode ON via su');
    } catch (e) {
      try {
        await batteryMonitor.executeCommand('svc data disable', 3000);
        await batteryMonitor.executeCommand('svc wifi disable', 3000);
        console.log('Network disabled via svc');
      } catch (e2) {
        console.log('Warning: Cannot disable network');
      }
    }

    await new Promise(r => setTimeout(r, 3000));

    try {
      await batteryMonitor.executeCommand('su -c "settings put global airplane_mode_on 0"', 3000);
      await batteryMonitor.executeCommand('su -c "am broadcast -a android.intent.action.AIRPLANE_MODE --ez state false"', 3000);
      console.log('Airplane mode OFF via su');
    } catch (e) {
      try {
        await batteryMonitor.executeCommand('svc data enable', 3000);
        await batteryMonitor.executeCommand('svc wifi enable', 3000);
        console.log('Network enabled via svc');
      } catch (e2) {
        console.log('Warning: Cannot enable network');
      }
    }

    await new Promise(r => setTimeout(r, 5000));

    const elapsed = Date.now() - toggleStart;
    console.log(`Airplane mode toggle complete in ${elapsed}ms`);

    if (global.gc) {
      global.gc();
    }

    return true;
  } catch (error) {
    console.error('Failed to toggle airplane mode:', error.message);
    return false;
  }
}

app.post('/execute', async (req, res) => {
  const requestData = req.body;
  const requestId = requestData.id || 'unknown';

  const batteryInfo = await batteryMonitor.readBatteryInfo();
  const batteryStatus = batteryMonitor.getStatusSummary();

  console.log(`[${requestId}] Received: ${requestData.method} ${requestData.url.substring(0, 50)}`);
  console.log(`[${requestId}] Battery: ${batteryStatus.temperature}°C, ${batteryStatus.level}%, ${batteryStatus.charging ? 'charging' : 'discharging'}`);

  if (batteryMonitor.shouldCooldown()) {
    res.status(503).json({
      id: requestData.id,
      error: `battery_cooling: ${batteryStatus.temperature}°C`,
      battery: batteryInfo
    });
    return;
  }

  const enqueueResult = requestQueue.enqueue({
    request: requestData,
    resolve: async (result) => {
      const finalBattery = await batteryMonitor.readBatteryInfo();
      res.json({
        id: requestData.id,
        status_code: result.statusCode,
        headers: result.headers,
        body: result.body,
        battery: {
          before: {
            temperature: batteryInfo.temperature,
            level: batteryInfo.level
          },
          after: {
            temperature: finalBattery.temperature,
            level: finalBattery.level
          }
        }
      });
      console.log(`[${requestId}] Completed: ${result.statusCode}, Battery: ${finalBattery.temperature.toFixed(1)}°C`);
    },
    reject: (error) => {
      res.json({
        id: requestData.id,
        error: error.message,
        battery: batteryInfo
      });
      console.log(`[${requestId}] Failed: ${error.message}`);
    },
    timeout: REQUEST_TIMEOUT
  });

  if (!enqueueResult.success) {
    res.status(503).json({
      id: requestData.id,
      error: `${enqueueResult.reason}`,
      battery: batteryInfo
    });
    console.log(`[${requestId}] Rejected: ${enqueueResult.reason}`);
  }
});

app.post('/cooldown', async (req, res) => {
  const { duration, reason } = req.body;
  const batteryInfo = await batteryMonitor.readBatteryInfo();

  console.log(`⚠️  Gateway requested cooldown: ${reason || 'overheat protection'}, ${duration || 120}s`);
  batteryMonitor.startCooldown((duration || 120) * 1000);

  res.json({
    status: 'cooling',
    duration: duration || 120,
    reason: reason || 'overheat',
    battery: batteryInfo
  });
});

app.get('/battery', async (req, res) => {
  const batteryInfo = await batteryMonitor.readBatteryInfo();
  res.json({
    client_id: CLIENT_ID,
    battery: batteryInfo,
    battery_status: batteryMonitor.getStatusSummary(),
    protection: {
      high_temp_threshold: HIGH_TEMP_THRESHOLD,
      critical_temp_threshold: CRITICAL_TEMP_THRESHOLD,
      safe_temp_threshold: SAFE_TEMP_THRESHOLD,
      is_overheated: batteryMonitor.isOverheated(),
      is_critical: batteryMonitor.isCriticalOverheat(),
      is_overcharged: batteryMonitor.isBatteryOvercharged()
    }
  });
});

app.get('/health', async (req, res) => {
  const mem = process.memoryUsage();
  const batteryInfo = await batteryMonitor.readBatteryInfo();

  res.json({
    status: batteryMonitor.isCoolingDown ? 'cooling' : 'ok',
    client_id: CLIENT_ID,
    uptime: process.uptime(),
    memory: {
      rss: Math.round(mem.rss / 1024 / 1024),
      heapUsed: Math.round(mem.heapUsed / 1024 / 1024),
      heapTotal: Math.round(mem.heapTotal / 1024 / 1024)
    },
    battery: batteryInfo,
    battery_status: batteryMonitor.getStatusSummary(),
    queue: requestQueue.getStats(),
    loadavg: os.loadavg()
  });
});

app.get('/stats', async (req, res) => {
  const mem = process.memoryUsage();
  const batteryInfo = await batteryMonitor.readBatteryInfo();

  res.json({
    client_id: CLIENT_ID,
    uptime: process.uptime(),
    memory_mb: Math.round(mem.rss / 1024 / 1024),
    battery: batteryInfo,
    queue: requestQueue.getStats(),
    platform: os.platform(),
    cpus: os.cpus().length
  });
});

let lastHeartbeat = 0;
async function registerWithGateway() {
  try {
    const batteryInfo = await batteryMonitor.readBatteryInfo();
    const clientUrl = `http://${CLIENT_HOST}:${CLIENT_PORT}`;

    await axiosInstance.post(`${GATEWAY_URL}/register_client`, {
      client_id: CLIENT_ID,
      client_url: clientUrl,
      battery: batteryInfo
    }, { timeout: 10000 });

    lastHeartbeat = Date.now();
    console.log(`Registered with gateway: ${GATEWAY_URL}`);
    console.log(`Battery: ${batteryInfo.temperature.toFixed(1)}°C, ${batteryInfo.level}%`);
    return true;
  } catch (error) {
    console.error('Failed to register with gateway:', error.code || error.message);
    return false;
  }
}

let consecutiveHeartbeatFailures = 0;
const MAX_HEARTBEAT_FAILURES = 10;

async function batteryMonitorLoop() {
  while (true) {
    try {
      const batteryInfo = await batteryMonitor.readBatteryInfo();

      if (batteryMonitor.isCriticalOverheat() && !batteryMonitor.isCoolingDown) {
        console.log(`🔥 CRITICAL: Battery temperature ${batteryInfo.temperature.toFixed(1)}°C!`);
        batteryMonitor.startCooldown(180000);
      }

      if (batteryMonitor.isCoolingDown) {
        await batteryMonitor.checkCooldownComplete();
      }

      if (Date.now() - requestQueue.lastBatteryReport > 15000) {
        try {
          await axiosInstance.post(`${GATEWAY_URL}/battery_report`, {
            client_id: CLIENT_ID,
            battery: batteryInfo,
            battery_status: batteryMonitor.getStatusSummary(),
            cooling: batteryMonitor.isCoolingDown
          }, { timeout: 5000 });
          requestQueue.lastBatteryReport = Date.now();
        } catch (e) {}
      }

    } catch (e) {
      console.warn('Battery monitor error:', e.message);
    }

    await new Promise(r => setTimeout(r, BATTERY_MONITOR_INTERVAL));
  }
}

async function heartbeatLoop() {
  while (true) {
    try {
      const batteryInfo = await batteryMonitor.readBatteryInfo();

      await axiosInstance.get(`${GATEWAY_URL}/health`, {
        timeout: 5000,
        params: {
          client_id: CLIENT_ID,
          battery_temp: batteryInfo.temperature,
          battery_level: batteryInfo.level,
          charging: batteryInfo.isCharging,
          cooling: batteryMonitor.isCoolingDown
        }
      });

      lastHeartbeat = Date.now();
      consecutiveHeartbeatFailures = 0;

      if (batteryMonitor.isCoolingDown) {
        console.log(`Cooling mode: ${batteryInfo.temperature.toFixed(1)}°C, target <${SAFE_TEMP_THRESHOLD}°C`);
      }

    } catch (error) {
      consecutiveHeartbeatFailures++;
      console.log(`Gateway unreachable (${consecutiveHeartbeatFailures}/${MAX_HEARTBEAT_FAILURES})`);

      if (consecutiveHeartbeatFailures >= 3) {
        console.log('Attempting to re-register...');
        await registerWithGateway();
      }

      if (consecutiveHeartbeatFailures >= MAX_HEARTBEAT_FAILURES) {
        console.error('Too many failures, triggering restart...');
        process.exit(1);
      }
    }

    if (global.gc) {
      global.gc();
    }

    await new Promise(r => setTimeout(r, 15000));
  }
}

function monitorMemory() {
  const mem = process.memoryUsage();
  const heapLimit = 200 * 1024 * 1024;

  if (mem.heapUsed > heapLimit) {
    console.warn(`Memory limit reached: ${Math.round(mem.heapUsed / 1024 / 1024)}MB`);
    if (global.gc) {
      global.gc();
    }
  }
}

setInterval(monitorMemory, 30000);

process.on('uncaughtException', (err) => {
  console.error('Uncaught exception:', err.message);
  console.error(err.stack);
});

process.on('unhandledRejection', (reason, promise) => {
  console.error('Unhandled rejection:', reason);
});

process.on('SIGTERM', () => {
  console.log('SIGTERM received, shutting down gracefully');
  process.exit(0);
});

process.on('SIGINT', () => {
  console.log('SIGINT received, shutting down gracefully');
  process.exit(0);
});

async function main() {
  console.log(`Starting phone client with battery protection...`);
  console.log(`Client ID: ${CLIENT_ID}`);
  console.log(`Port: ${CLIENT_PORT}`);
  console.log(`Gateway: ${GATEWAY_URL}`);
  console.log(`Max queue: ${MAX_QUEUE_SIZE}`);
  console.log(`Timeout: ${REQUEST_TIMEOUT}ms`);
  console.log();
  console.log(`🔋 Battery Protection Settings:`);
  console.log(`   High temp threshold: ${HIGH_TEMP_THRESHOLD}°C`);
  console.log(`   Critical temp threshold: ${CRITICAL_TEMP_THRESHOLD}°C`);
  console.log(`   Safe temp threshold: ${SAFE_TEMP_THRESHOLD}°C`);
  console.log();

  const initialBattery = await batteryMonitor.readBatteryInfo();
  console.log(`Initial battery: ${initialBattery.temperature.toFixed(1)}°C, ${initialBattery.level}%, ${initialBattery.status}`);
  console.log();

  const server = app.listen(CLIENT_PORT, CLIENT_HOST, async () => {
    console.log(`Phone client running on ${CLIENT_HOST}:${CLIENT_PORT}`);

    await registerWithGateway();

    const heartbeatThread = heartbeatLoop();
    const batteryThread = batteryMonitorLoop();
  });

  server.keepAliveTimeout = 65000;
  server.headersTimeout = 66000;
}

main().catch(err => {
  console.error('Startup error:', err);
  process.exit(1);
});
