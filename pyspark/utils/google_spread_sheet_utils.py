# import pandas as pd
# from gspread_layer import gspread
import gspread
import json

# from gspread_layer.gspread_dataframe import set_with_dataframe
from oauth2client.service_account import ServiceAccountCredentials
from google.oauth2.credentials import Credentials
from typing import List, Optional, Union
import string
import builtins
from decimal import Decimal
from datetime import datetime, date
from base import BaseConfig


class GoogleSheetsManager:
    def __init__(
        self, service_account_path: Union[str, dict] = BaseConfig.GOOGLE_API_KEY
    ):
        """
        Google Sheets Manager 초기화

        Args:
            service_account_path (str): 서비스 계정 키 파일 경로
        """
        # 스코프 설정
        self.scope = [
            "https://spreadsheets.google.com/feeds",
            "https://www.googleapis.com/auth/drive",
        ]

        # 서비스 계정 키 파일로 인증 (파일 경로 또는 dict 지원)
        if isinstance(service_account_path, dict):
            self.creds = ServiceAccountCredentials.from_json_keyfile_dict(
                service_account_path, self.scope
            )
        else:
            self.creds = ServiceAccountCredentials.from_json_keyfile_name(
                service_account_path, self.scope
            )
        self.client = gspread.authorize(self.creds)
        # service_account_info = json.loads(service_account_path)  # 또는 dict
        # self.creds = Credentials.from_service_account_info(
        #     service_account_info, scopes=self.scope
        # )
        # self.client = gspread.authorize(self.creds)

    @staticmethod
    def _to_sheet_value(v):
        if v is None:
            return ""
        if isinstance(v, Decimal):
            return float(v)
        if isinstance(v, (datetime, date)):
            return v.isoformat()
        if isinstance(v, bool):
            return v
        if isinstance(v, (int, float, str)):
            return v
        return str(v)

    @staticmethod
    def _column_index_to_letter(index):
        letters = ""
        while index > 0:
            index, remainder = divmod(index - 1, 26)
            letters = chr(65 + remainder) + letters
        return letters

    @staticmethod
    def _column_letter_to_index(letter):
        letter = letter.upper()
        index = 0
        for ch in letter:
            if not ("A" <= ch <= "Z"):
                raise ValueError(f"Invalid column letter: {letter}")
            index = index * 26 + (ord(ch) - ord("A") + 1)
        return index

    @staticmethod
    def _parse_a1(a1):
        a1 = a1.strip()
        i = 0
        while i < len(a1) and a1[i].isalpha():
            i += 1
        col_letter = a1[:i]
        row_part = a1[i:]
        if not col_letter or not row_part.isdigit():
            raise ValueError(f"Invalid A1 notation: {a1}")
        row_index = int(row_part)
        col_index = GoogleSheetsManager._column_letter_to_index(col_letter)
        return col_letter.upper(), row_index, col_index

    @staticmethod
    def _append_rows_at_anchor(
        ws, anchor_a1, values, value_input_option="USER_ENTERED"
    ):
        if not values:
            print("No rows to append")
            return
        col_letter, anchor_row, col_index = GoogleSheetsManager._parse_a1(anchor_a1)
        last_in_col = len(ws.col_values(col_index))
        start_row = builtins.max(anchor_row, last_in_col + 1)
        num_cols = len(values[0])
        end_col_index = col_index + num_cols - 1
        end_col_letter = GoogleSheetsManager._column_index_to_letter(end_col_index)
        end_row = start_row + len(values) - 1
        range_name = f"{col_letter}{start_row}:{end_col_letter}{end_row}"
        ws.update(range_name, values, value_input_option=value_input_option)
        print(f"Updated range {range_name}")

    def _open_worksheet(
        self,
        sheet_name: Optional[str] = None,
        worksheet_name: Optional[str] = None,
        sheet_id: Optional[str] = None,
        worksheet_gid: Optional[int] = None,
    ):
        """
        Spreadsheet / Worksheet 를 이름 또는 ID로 안전하게 여는 헬퍼.

        우선순위:
        - sheet_id 가 있으면 ID로 열기, 없으면 sheet_name 으로 열기
        - worksheet_gid 가 있으면 ID로 탭 선택, 없으면 worksheet_name 으로 선택
        """
        if sheet_id:
            spreadsheet = self.client.open_by_key(sheet_id)
        elif sheet_name:
            spreadsheet = self.client.open(sheet_name)
        else:
            raise ValueError("Either sheet_id or sheet_name must be provided")

        if worksheet_gid is not None:
            worksheet = None
            # gspread 버전에 따라 메서드명이 다를 수 있어 호환 처리
            if hasattr(spreadsheet, "get_worksheet_by_id"):
                worksheet = spreadsheet.get_worksheet_by_id(worksheet_gid)
            if worksheet is None:
                worksheet = next(
                    ws for ws in spreadsheet.worksheets() if ws.id == worksheet_gid
                )
        elif worksheet_name:
            worksheet = spreadsheet.worksheet(worksheet_name)
        else:
            raise ValueError("Either worksheet_gid or worksheet_name must be provided")

        return worksheet

    def append_df_to_sheet(
        self,
        sheet_name,
        worksheet_name,
        df,
        anchor_a1,
        value_input_option="USER_ENTERED",
        sheet_id: Optional[str] = None,
        worksheet_gid: Optional[int] = None,
    ):
        """
        예시: 원하는 앵커(A1 표기)로 지정하여 해당 열의 마지막 아래부터 이어 붙이기
        append_df_to_sheet("CROSS Network - Executive Summary_Ver -mina", "RAW", df, "B1")
        """
        values = df.rdd.map(
            lambda r: [GoogleSheetsManager._to_sheet_value(v) for v in r]
        ).collect()
        ws = self._open_worksheet(
            sheet_name=sheet_name,
            worksheet_name=worksheet_name,
            sheet_id=sheet_id,
            worksheet_gid=worksheet_gid,
        )
        GoogleSheetsManager._append_rows_at_anchor(
            ws, anchor_a1, values, value_input_option=value_input_option
        )

    def overwrite_df_to_sheet(
        self,
        sheet_name,
        worksheet_name,
        df,
        anchor_a1,
        sheet_id: Optional[str] = None,
        worksheet_gid: Optional[int] = None,
    ):
        """
        예시: 원하는 앵커에 df를 덮어쓰기
        overwrite_df_to_sheet("CROSS KPI Dashboard v2.1-mina", "온보딩게임현황", df, anchor_a1="B4")
        """
        worksheet = self._open_worksheet(
            sheet_name=sheet_name,
            worksheet_name=worksheet_name,
            sheet_id=sheet_id,
            worksheet_gid=worksheet_gid,
        )

        data_values = df.collect()  # DataFrame을 리스트로 변환
        num_rows = len(data_values)
        num_cols = len(data_values[0]) if num_rows > 0 else 0

        start_row = int(anchor_a1[1:])
        end_row = start_row + num_rows - 1
        end_col_letter = chr(ord(f"{anchor_a1[0]}") + num_cols - 1)

        range_name = f"{anchor_a1[0]}{start_row}:{end_col_letter}{end_row}"
        worksheet.update(range_name, data_values)

    def read_sheet_to_df(
        self,
        sheet_name,
        worksheet_name,
        range_a1=None,
        header=True,
        columns=None,
        sheet_id: Optional[str] = None,
        worksheet_gid: Optional[int] = None,
    ):
        """
        예시: Google Sheet의 지정 범위를 읽어 Spark DataFrame으로 반환
        read_sheet_to_df("CROSS KPI Dashboard v2.1-mina", "온보딩게임현황", range_a1="B3:I100")
        """
        if header and columns is not None:
            raise ValueError("header=True와 columns를 동시에 설정할 수 없습니다.")

        worksheet = self._open_worksheet(
            sheet_name=sheet_name,
            worksheet_name=worksheet_name,
            sheet_id=sheet_id,
            worksheet_gid=worksheet_gid,
        )
        values = worksheet.get(range_a1) if range_a1 else worksheet.get_all_values()

        if not values:
            # return spark.createDataFrame([], schema=StructType([]))
            return [], []

        import builtins

        max_len = builtins.max(len(r) for r in values)
        values = [r + [""] * (max_len - len(r)) for r in values]

        if columns is not None:
            header = False

        if header:
            header_row = values[0]
            data_rows = values[1:]
            # return spark.createDataFrame(data_rows, schema=header_row)
            return data_rows, header_row
        else:
            data_rows = values
            col_names = columns if columns else [f"c{i+1}" for i in range(max_len)]
            # return spark.createDataFrame(data_rows, schema=col_names)
            return data_rows, col_names


# 사용 예제
# if __name__ == "__main__":
#     # 매니저 초기화
#     manager = GoogleSheetsManager(
#         "/Users/mina/nx-mina/test/scripts/nexus_de_service_account.json"
#     )

#     # 예제 데이터 생성
#     sample_data = [
#         ["Name", "Age", "City"],
#         ["Alice", 25, "Seoul"],
#         ["Bob", 30, "Busan"],
#         ["Charlie", 35, "Incheon"],
#     ]

#     # 데이터 쓰기
#     success = manager.write_data(
#         sheet_name="CROSS KPI Dashboard v2.1-mina",
#         worksheet_name="온보딩게임현황",
#         data=sample_data,
#         start_col="B",
#         start_row=4,
#     )

#     if success:
#         # 데이터 읽기
#         df = manager.read_data(
#             sheet_name="CROSS KPI Dashboard v2.1-mina",
#             worksheet_name="온보딩게임현황",
#             start_col="B",
#             end_col="D",
#             start_row=4,
#             end_row=7,
#             include_headers=True,
#         )

#         if df is not None:
#             print(df)
