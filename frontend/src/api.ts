// API entry point used by the app. A demo build (VITE_DEMO=1) swaps in the
// static stand-in that replays a recorded run; the normal build talks to the
// FastAPI backend.
import * as demo from "./demo/demoApi";
import * as live from "./liveApi";

const api: typeof live = import.meta.env.VITE_DEMO === "1" ? demo : live;

export const getBootstrap = api.getBootstrap;
export const getWorkspace = api.getWorkspace;
export const completeOnboarding = api.completeOnboarding;
export const reviewHistoricalUpload = api.reviewHistoricalUpload;
export const sendChatMessage = api.sendChatMessage;
export const getChatHistory = api.getChatHistory;
export const submitActualEntry = api.submitActualEntry;
export const submitServicePlan = api.submitServicePlan;
export const refreshWorkspace = api.refreshWorkspace;
export const retrySetupBootstrap = api.retrySetupBootstrap;
export const deleteOperator = api.deleteOperator;
export const isDemo = import.meta.env.VITE_DEMO === "1";
