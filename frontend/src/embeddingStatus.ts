import axios from 'axios';
export function embeddingsUnconfigured(error:unknown) {
  if(!axios.isAxiosError(error)||error.response?.status!==503) return false;
  const data=error.response.data;
  const message=typeof data==='string'?data:data?.error?.message??data?.detail??data?.message;
  return typeof message==='string'&&message.trim().toLowerCase()==='embeddings service is not configured';
}
