// Static demo stand-in for ./api.ts: serves a recorded run exported by
// scripts/demo/export_demo_fixtures.py. Nothing is sent anywhere; actions
// replay recorded results and live only in memory for this page view.
import type { ChatMessage, SuggestedMessage, Workspace } from "../types";
import type * as LiveApi from "../liveApi";

type Variant = "workspace" | "workspace-actual" | "workspace-plan" | "workspace-actual-plan";
type ChatFixture = {
  byDay: Record<string, string>;
  byDate: Record<string, string>;
  tonight: string;
  tomorrow: string;
  weather: string;
  fallback: string;
  seed: { role: string; content: string }[];
  suggestions: SuggestedMessage[];
};
type Meta = { referenceDate: string; operatorId: string; actualDueDate: string; planDate: string };

const fixtureLoaders = import.meta.glob("./fixtures/*.json", { import: "default" });
const cache = new Map<string, Promise<unknown>>();

function fixture<T>(name: string): Promise<T> {
  const key = `./fixtures/${name}.json`;
  const load = fixtureLoaders[key];
  if (!load) {
    return Promise.reject(new Error(`Demo data "${name}" is missing. Run scripts/demo/export_demo_fixtures.py.`));
  }
  if (!cache.has(key)) {
    cache.set(key, load());
  }
  return cache.get(key) as Promise<T>;
}

const state = { actualLogged: false, planSaved: false, chat: null as ChatMessage[] | null, nextId: 1 };

function clone<T>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T;
}

function message(role: string, content: string, createdAt: string): ChatMessage {
  return { messageId: state.nextId++, role, content, kind: "message", createdAt };
}

async function chatLog(base: Workspace): Promise<ChatMessage[]> {
  if (!state.chat) {
    const chat = await fixture<ChatFixture>("chat");
    const stamp = base.chat.messages[0]?.createdAt ?? new Date().toISOString();
    state.chat = [
      ...base.chat.messages.map((m) => ({ ...m, messageId: state.nextId++ })),
      ...chat.seed.map((m) => message(m.role, m.content, stamp)),
    ];
  }
  return state.chat;
}

async function currentWorkspace(): Promise<Workspace> {
  const variant: Variant =
    state.actualLogged && state.planSaved
      ? "workspace-actual-plan"
      : state.actualLogged
        ? "workspace-actual"
        : state.planSaved
          ? "workspace-plan"
          : "workspace";
  const workspace = clone(await fixture<Workspace>(variant));
  workspace.chat.messages = [...(await chatLog(workspace))];
  return workspace;
}

const DAY_ALIASES: Record<string, string> = {
  monday: "mon", tuesday: "tue", wednesday: "wed", thursday: "thu", friday: "fri", saturday: "sat", sunday: "sun",
};
const MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];

function answerFor(text: string, chat: ChatFixture): string {
  const q = text.toLowerCase();
  const dated = q.match(new RegExp(`(${MONTHS.join("|")})[a-z]*\\.?\\s+(\\d{1,2})`)) ?? q.match(/\b(\d{1,2})(st|nd|rd|th)\b/);
  if (dated) {
    const day = Number(dated[2] && /^\d+$/.test(dated[2]) ? dated[2] : dated[1]);
    const hit = Object.keys(chat.byDate).find((iso) => Number(iso.slice(8, 10)) === day);
    if (hit) return chat.byDate[hit];
  }
  if (/\btonight\b|\btoday\b/.test(q)) return chat.tonight;
  if (/\btomorrow\b/.test(q)) return chat.tomorrow;
  for (const [full, short] of Object.entries(DAY_ALIASES)) {
    if (new RegExp(`\\b(${full}|${short})\\b`).test(q) && chat.byDay[short]) return chat.byDay[short];
  }
  if (/weather|rain|snow|cold|storm|temperature|forecast/.test(q)) return chat.weather;
  return chat.fallback;
}

export const getBootstrap: typeof LiveApi.getBootstrap = () => fixture("bootstrap");

export const getWorkspace: typeof LiveApi.getWorkspace = () => currentWorkspace();

export const completeOnboarding: typeof LiveApi.completeOnboarding = async () => {
  throw new Error("Adding a restaurant is turned off in this demo. It replays one recorded restaurant.");
};

export const reviewHistoricalUpload: typeof LiveApi.reviewHistoricalUpload = async () => {
  throw new Error("History upload is turned off in this demo.");
};

export const sendChatMessage: typeof LiveApi.sendChatMessage = async (operatorId, text) => {
  const chat = await fixture<ChatFixture>("chat");
  const base = await currentWorkspace();
  const log = await chatLog(base);
  const now = new Date().toISOString();
  const reply = answerFor(text, chat);
  log.push(message("operator", text, now), message("assistant", reply, now));
  return {
    operatorId,
    assistantMessage: reply,
    phase: base.chat.phase,
    suggestedMessages: chat.suggestions,
    workspace: await currentWorkspace(),
  };
};

export const getChatHistory: typeof LiveApi.getChatHistory = async () => {
  const base = await currentWorkspace();
  return { messages: base.chat.messages, hasMore: false };
};

export const submitActualEntry: typeof LiveApi.submitActualEntry = async () => {
  const recorded = await fixture<Awaited<ReturnType<typeof LiveApi.submitActualEntry>>["result"]>("result-actual");
  state.actualLogged = true;
  return {
    result: { ...recorded, message: `Demo replay: ${recorded.message} Your entry is not saved.` },
    workspace: await currentWorkspace(),
  };
};

export const submitServicePlan: typeof LiveApi.submitServicePlan = async () => {
  const recorded = await fixture<Awaited<ReturnType<typeof LiveApi.submitServicePlan>>["result"]>("result-plan");
  state.planSaved = true;
  return {
    result: { ...recorded, message: `Demo replay of a recorded plan: ${recorded.message} Your entry is not saved.` },
    workspace: await currentWorkspace(),
  };
};

export const refreshWorkspace: typeof LiveApi.refreshWorkspace = async () => {
  const meta = await fixture<Meta>("meta");
  return {
    result: { success: true, message: `This demo replays a forecast recorded on ${meta.referenceDate}, so there is nothing new to fetch.` },
    workspace: await currentWorkspace(),
  };
};

export const retrySetupBootstrap: typeof LiveApi.retrySetupBootstrap = async () => {
  const workspace = await currentWorkspace();
  return { setupBootstrap: workspace.setupBootstrap!, workspace };
};

export const deleteOperator: typeof LiveApi.deleteOperator = async () => {
  throw new Error("Deleting is turned off in this demo.");
};
