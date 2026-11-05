import { Alert, Button } from "antd";
import { errorMessage } from "../api";
import StatusTag from './StatusTag';
export default function QueryNotice({ query }: {
  query: {
    isError: boolean;
    error: unknown;
    refetch: () => unknown;
    dataUpdatedAt: number;
    isFetching: boolean;
  };
}) {
  return query.isError ? (
    <Alert
      className="query-error"
      showIcon
      type="warning"
      message={<><StatusTag value="error" /> 数据暂时不可用</>}
      description={errorMessage(query.error)}
      action={<Button onClick={() => void query.refetch()}>重试</Button>}
    />
  ) : null;
}
