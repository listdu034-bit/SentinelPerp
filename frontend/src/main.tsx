import React from "react";
import ReactDOM from "react-dom/client";
import { ConfigProvider, theme } from "antd";
import { color } from "./colors";
import zhCN from "antd/locale/zh_CN";
import { QueryClientProvider } from "@tanstack/react-query";
import { BrowserRouter } from "react-router-dom";
import { queryClient } from "./api";
import App from "./App";
import "antd/dist/reset.css";
import "./style.css";
ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <ConfigProvider
      locale={zhCN}
      theme={{
        algorithm: [theme.darkAlgorithm, theme.compactAlgorithm],
        token: {
          colorPrimary: color('accent'),
          colorBgBase: color('ink-0'),
          colorBgContainer: color('ink-1'),
          colorBgElevated: color('ink-2'),
          colorBorder: color('line-2'),
          colorBorderSecondary: color('line'),
          colorText: color('tx-1'),
          colorTextSecondary: color('tx-2'),
          colorTextTertiary: color('tx-3'),
          colorSuccess: color('up'),
          colorWarning: color('warn'),
          colorError: color('warn'),
          borderRadius: 4,
          fontSize: 13,
          fontSizeSM: 13,
        },
        components: {
          Layout: { siderBg: color('ink-1'), bodyBg: color('ink-0'), headerBg: color('ink-1') },
          Menu: {
            fontSize: 13,
            itemHeight: 30,
            itemMarginBlock: 1,
            groupTitleFontSize: 11,
            darkItemBg: color('ink-1'),
            darkSubMenuItemBg: color('ink-1'),
            darkItemSelectedBg: color('accent-bg'),
            darkItemColor: color('tx-2'),
            darkItemSelectedColor: color('tx-1'),
            darkGroupTitleColor: color('tx-3'),
            darkItemHoverBg: color('ink-2'),
          },
          Table: { fontSize: 13, cellFontSize: 13, cellFontSizeSM: 13, headerSplitColor: 'transparent', bodySortBg:'transparent', headerSortActiveBg:'transparent', cellPaddingBlockSM: 4, rowHoverBg: color('ink-2'), headerBg: color('ink-1') },
          Form: {fontSize:13,labelFontSize:13},
          Input: {fontSize:13,inputFontSize:13,inputFontSizeSM:13,inputFontSizeLG:13},
          Button: {fontSize:13,contentFontSize:13,contentFontSizeSM:13,contentFontSizeLG:13},
          Select: {fontSize:13},
          Radio: {fontSize:13,fontSizeSM:13},
          Descriptions: {fontSize:13,fontSizeSM:13},
        },
      }}
    >
      <QueryClientProvider client={queryClient}>
        <BrowserRouter>
          <App />
        </BrowserRouter>
      </QueryClientProvider>
    </ConfigProvider>
  </React.StrictMode>,
);
