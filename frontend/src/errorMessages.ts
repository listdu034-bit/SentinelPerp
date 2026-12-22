// Exact backend messages only: unknown and provider-specific text is preserved.
export const backendErrorMessages: Readonly<Record<string,string>> = {
  'Database unavailable':'数据库暂不可用，请稍后重试',
  'Database request timed out':'数据库请求超时，请重试',
  'start_time must precede end_time':'开始时间必须早于结束时间',
  'Invalid request':'请求参数无效，请检查后重试',
  'Dependency unavailable':'依赖服务暂不可用，请稍后重试',
  'Internal server error':'服务内部错误，请稍后重试',
  'Not authenticated':'请先登录',
  'Invalid authentication credentials':'登录凭据无效，请重新登录',
};
export const translateBackendError = (message:string) =>
  Object.prototype.hasOwnProperty.call(backendErrorMessages,message) ? backendErrorMessages[message] : message;
