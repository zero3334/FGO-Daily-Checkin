// FGO 签到 Cloudflare Worker + Durable Object
// 北京时间每天随机执行一次
// Cron 只负责检查和修复 Alarm，不直接触发签到
//
// 去重是两层的，缺一不可：
//   闸门 A：DO 自己的 storage 里记「今天已发过」——挡住同一个实例的 alarm 重试
//           （Durable Object 的 alarm 是「至少一次」投递，handler 中途失败会重投）。
//   闸门 B：dispatch 前先查 GitHub 今天的 workflow 运行记录——挡住「存在多个
//           Durable Object 实例」的情况（历史部署残留的旧实例有独立 storage 和
//           独立 alarm，每层本地记录互相看不见，各自都会发一次）。

const API = "https://api.github.com";
const SCHEDULER_NAME = "fgo-daily-checkin";

const DEFAULT_WINDOW_START = "07:05";
const DEFAULT_WINDOW_END = "07:15";

const MINUTE_MS = 60 * 1000;
const DAY_MS = 24 * 60 * MINUTE_MS;
const SHANGHAI_OFFSET_MS = 8 * 60 * MINUTE_MS;

// 存储键：记录最近一次已发起的 dispatch 的「北京日期」，如 "2026-11-28"
const DISPATCH_DAY_KEY = "lastDispatchDay";
const DISPATCH_AT_KEY = "lastDispatchAt";

export default {
  // Cron 定时检查 Alarm
  async scheduled(event, env, ctx) {
    console.log(
      "Scheduler heartbeat:",
      event.cron,
      new Date(event.scheduledTime).toISOString()
    );

    const id = env.CHECKIN_SCHEDULER.idFromName(SCHEDULER_NAME);
    const stub = env.CHECKIN_SCHEDULER.get(id);

    ctx.waitUntil(
      stub
        .fetch("https://scheduler.internal/ensure")
        .then(async (res) => {
          console.log("Scheduler ensure:", res.status, await res.text());
        })
        .catch((error) => {
          console.error("Scheduler heartbeat error:", error);
        })
    );
  },

  // HTTP 手动触发
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname !== "/trigger") {
      return Response.json({
        ok: true,
        usage: "GET /trigger?key=YOUR_TRIGGER_KEY",
      });
    }

    const key = (env.TRIGGER_KEY || "").trim();

    const auth = (request.headers.get("Authorization") || "").replace(
      /^Bearer\s+/i,
      ""
    );

    const provided = (
      url.searchParams.get("key") ||
      request.headers.get("X-Trigger-Key") ||
      auth ||
      ""
    ).trim();

    if (!key) {
      return new Response("服务端未配置 TRIGGER_KEY", { status: 500 });
    }

    if (provided !== key) {
      return new Response("forbidden: key 不匹配", { status: 401 });
    }

    // 手动触发不走去重：你按的就是「现在就跑一次」
    const result = await dispatch(env, "manual");

    return new Response(result.body + "\n", {
      status: result.status,
      headers: {
        "Content-Type": "text/plain; charset=utf-8",
      },
    });
  },
};

export class CheckinScheduler {
  constructor(state, env) {
    this.state = state;
    this.env = env;
  }

  // 检查现有 Alarm 是否符合当前配置
  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname !== "/ensure") {
      return new Response("not found", { status: 404 });
    }

    const now = Date.now();
    const todayKey = shanghaiDayKey(now);

    const lastDispatchDay = await this.state.storage.get(DISPATCH_DAY_KEY);

    // 这个实例今天已经发过（或者今天全局已经有运行记录），
    // 就不要再往今天剩余的窗口里补一个 alarm。
    let dispatchedToday = lastDispatchDay === todayKey;

    if (!dispatchedToday && (await findRunSince(this.env, shanghaiDayStartUtc(now)))) {
      dispatchedToday = true;

      await this.state.storage.put(DISPATCH_DAY_KEY, todayKey);
    }

    const existing = await this.state.storage.getAlarm();

    if (existing !== null) {
      const bounds = getWindowBounds(
        new Date(existing),
        this.env.WINDOW_START || DEFAULT_WINDOW_START,
        this.env.WINDOW_END || DEFAULT_WINDOW_END
      );

      // Alarm 仍在未来，且处于当前配置的时间窗口内
      if (
        existing > now &&
        existing >= bounds.start &&
        existing < bounds.end
      ) {
        return Response.json({
          ok: true,
          action: "retained",
          scheduledAt: new Date(existing).toISOString(),
          dispatchedToday,
        });
      }

      // 旧时间不符合新配置，删除并重新安排
      console.log(
        "Old alarm invalid, replacing:",
        new Date(existing).toISOString()
      );

      await this.state.storage.deleteAlarm();
    }

    const scheduledAt = await this.scheduleUpcoming(dispatchedToday);

    return Response.json({
      ok: true,
      action: "created_or_replaced",
      scheduledAt: new Date(scheduledAt).toISOString(),
      dispatchedToday,
    });
  }

  // Durable Object 自动执行
  async alarm() {
    const now = Date.now();
    const todayKey = shanghaiDayKey(now);

    console.log(
      "Durable Object alarm fired:",
      new Date(now).toISOString(),
      "day:",
      todayKey
    );

    // 1) 先把明天的 alarm 排好：即使后面 dispatch 出错或实例被回收，
    //    调度链也不会断，更不会出现「没排下一天 → 又被补排到今天窗口」。
    try {
      const nextAt = await this.scheduleTomorrow(now);
      console.log("Next randomized run:", new Date(nextAt).toISOString());
    } catch (error) {
      console.error("Reschedule tomorrow failed:", error);
    }

    // 2) 闸门 A：本实例今天已经发过
    const lastDispatchDay = await this.state.storage.get(DISPATCH_DAY_KEY);

    if (lastDispatchDay === todayKey) {
      console.log("Already dispatched today (local guard), skip:", todayKey);

      return {
        ok: true,
        skipped: true,
        reason: "local-guard",
        day: todayKey,
      };
    }

    // 3) 闸门 B：GitHub 上今天是否已经有运行记录（跨 Durable Object 实例）
    const existingRun = await findRunSince(this.env, shanghaiDayStartUtc(now));

    if (existingRun) {
      console.log(
        "Already has a run today (global guard), skip:",
        existingRun.created_at,
        existingRun.html_url || existingRun.id
      );

      // 补上本地闸门，省掉后续不必要的查询
      await this.state.storage.put(DISPATCH_DAY_KEY, todayKey);

      return {
        ok: true,
        skipped: true,
        reason: "run-exists",
        day: todayKey,
      };
    }

    // 3.5) 错开几秒再复查一次：两个实例可能几乎同时触发，
    //      上一次查询时对方的运行记录还没出现在 GitHub 上。
    await sleep(3000 + Math.floor(Math.random() * 4000));

    const lateRun = await findRunSince(this.env, shanghaiDayStartUtc(Date.now()));

    if (lateRun) {
      console.log(
        "Another scheduler fired first (race guard), skip:",
        lateRun.created_at,
        lateRun.html_url || lateRun.id
      );

      await this.state.storage.put(DISPATCH_DAY_KEY, todayKey);

      return { ok: true, skipped: true, reason: "race-guard", day: todayKey };
    }

    // 4) 写前记录：即使这次执行被打断后重试，闸门 A 也会拦住
    await this.state.storage.put(DISPATCH_DAY_KEY, todayKey);
    await this.state.storage.put(DISPATCH_AT_KEY, new Date(now).toISOString());

    try {
      const result = await dispatch(this.env, "durable-object-alarm");
      console.log("Scheduled dispatch result:", result);

      return result;
    } catch (error) {
      console.error("Scheduled dispatch exception:", error);

      // 不抛出：一旦抛出，Cloudflare 会重试 alarm，又造成一次 dispatch
      return { ok: false, error: String(error) };
    }
  }

  // 安排当前或下一个可执行时间窗口
  async scheduleUpcoming(dispatchedToday) {
    const now = Date.now();

    const bounds = getWindowBounds(
      new Date(now),
      this.env.WINDOW_START || DEFAULT_WINDOW_START,
      this.env.WINDOW_END || DEFAULT_WINDOW_END
    );

    let start = bounds.start;
    let end = bounds.end;

    if (now >= end || dispatchedToday) {
      // 今天的窗口已结束，或今天已经触发过 → 安排明天
      start += DAY_MS;
      end += DAY_MS;
    } else if (now >= start) {
      // 当前已经进入窗口，从现在开始随机
      start = now + 1000;
    }

    return this.setRandomAlarm(start, end);
  }

  // 安排明天的随机时间
  async scheduleTomorrow(now) {
    const tomorrow = getWindowBounds(
      new Date((now || Date.now()) + DAY_MS),
      this.env.WINDOW_START || DEFAULT_WINDOW_START,
      this.env.WINDOW_END || DEFAULT_WINDOW_END
    );

    return this.setRandomAlarm(tomorrow.start, tomorrow.end);
  }

  // 设置随机 Alarm
  async setRandomAlarm(start, endExclusive) {
    if (endExclusive <= start) {
      throw new Error("Invalid alarm time window");
    }

    const span = endExclusive - start;

    const bytes = new Uint32Array(1);
    crypto.getRandomValues(bytes);

    const scheduledAt = start + (bytes[0] % span);

    await this.state.storage.setAlarm(scheduledAt);

    console.log(
      "Random alarm scheduled:",
      new Date(scheduledAt).toISOString()
    );

    return scheduledAt;
  }
}

// 解析 HH:MM
function parseTime(value, name) {
  const match = /^(\d{2}):(\d{2})$/.exec(value);

  if (!match) {
    throw new Error(`${name} must use HH:MM format`);
  }

  const hours = Number(match[1]);
  const minutes = Number(match[2]);

  if (hours > 23 || minutes > 59) {
    throw new Error(`Invalid ${name}: ${value}`);
  }

  return hours * 60 + minutes;
}

// 北京时间「年月日」，用来做每日幂等键
function shanghaiDayKey(timestamp) {
  const shanghai = new Date(timestamp + SHANGHAI_OFFSET_MS);

  return shanghai.toISOString().slice(0, 10);
}

// 北京时间当天 00:00 对应的 UTC 时间戳
function shanghaiDayStartUtc(timestamp) {
  const shanghai = new Date(timestamp + SHANGHAI_OFFSET_MS);

  shanghai.setUTCHours(0, 0, 0, 0);

  return shanghai.getTime() - SHANGHAI_OFFSET_MS;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// 查 GitHub：这个 workflow 在 since 之后有没有新的运行记录
async function findRunSince(env, sinceMs) {
  const owner = env.REPO_OWNER;
  const repo = env.REPO_NAME;
  const workflow = env.WORKFLOW_FILE || "checkin.yml";

  if (!owner || !repo || !env.GITHUB_PAT) {
    return null;
  }

  const created = encodeURIComponent(
    ">=" + new Date(sinceMs).toISOString()
  );

  const url =
    `${API}/repos/${owner}/${repo}/actions/workflows/${workflow}/runs?per_page=10&created=${created}`;

  try {
    const res = await fetch(url, {
      headers: {
        Authorization: `Bearer ${env.GITHUB_PAT}`,
        Accept: "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "fgo-cron-worker",
      },
    });

    if (!res.ok) {
      const text = await res.text();

      console.error(
        "List workflow runs failed, HTTP",
        res.status,
        text.slice(0, 300)
      );

      // 查不到就当没有，宁可多触发一次也不要漏掉当天的签到
      return null;
    }

    const data = await res.json();
    const runs = Array.isArray(data.workflow_runs) ? data.workflow_runs : [];

    return (
      runs.find((run) => new Date(run.created_at).getTime() >= sinceMs) || null
    );
  } catch (error) {
    console.error("List workflow runs exception:", error);

    return null;
  }
}

// 北京时间窗口转换成 UTC 时间戳
function getWindowBounds(date, startText, endText) {
  const startMinute = parseTime(startText, "WINDOW_START");

  let endMinute = parseTime(endText, "WINDOW_END");

  if (endMinute <= startMinute) {
    endMinute += 24 * 60;
  }

  const shanghai = new Date(date.getTime() + SHANGHAI_OFFSET_MS);

  shanghai.setUTCHours(0, 0, 0, 0);

  const shanghaiMidnightUtc = shanghai.getTime() - SHANGHAI_OFFSET_MS;

  return {
    start: shanghaiMidnightUtc + startMinute * MINUTE_MS,

    end: shanghaiMidnightUtc + endMinute * MINUTE_MS,
  };
}

// GitHub Actions Dispatch
async function dispatch(env, source) {
  const owner = env.REPO_OWNER;
  const repo = env.REPO_NAME;
  const workflow = env.WORKFLOW_FILE || "checkin.yml";
  const ref = env.REF || "main";

  console.log("========== GitHub Dispatch ==========");
  console.log("Source:", source);
  console.log("Repository:", `${owner}/${repo}`);
  console.log("Workflow:", workflow);
  console.log("Branch:", ref);

  if (!owner || !repo || !env.GITHUB_PAT) {
    const msg = "缺少配置: 需要 REPO_OWNER / REPO_NAME / GITHUB_PAT";

    console.error(msg);

    return {
      status: 500,
      body: msg,
    };
  }

  try {
    const url = `${API}/repos/${owner}/${repo}/actions/workflows/${workflow}/dispatches`;

    const res = await fetch(url, {
      method: "POST",

      headers: {
        Authorization: `Bearer ${env.GITHUB_PAT}`,
        Accept: "application/vnd.github+json",
        "Content-Type": "application/json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "fgo-cron-worker",
      },

      body: JSON.stringify({ ref }),
    });

    const responseText = await res.text();
    const ok = res.status === 204;

    console.log(
      source,
      "Dispatch:",
      ok ? "SUCCESS" : "FAILED",
      "HTTP:",
      res.status
    );

    if (!ok) {
      console.error("GitHub API Error:", responseText.slice(0, 500));
    }

    return {
      status: ok ? 200 : res.status,

      body: ok
        ? `已触发 ${owner}/${repo} ${workflow} (ref=${ref})`
        : `触发失败 HTTP ${res.status}: ${responseText.slice(0, 500)}`,
    };
  } catch (error) {
    console.error("GitHub request exception:", error);

    return {
      status: 500,
      body: `请求异常: ${error.message}`,
    };
  }
      }
