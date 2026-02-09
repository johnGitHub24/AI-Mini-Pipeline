# -*- coding: utf-8 -*-
"""
Models 模組初始化檔案
===================

這個檔案讓 `models` 目錄成為一個 Python 套件（package）。

學習重點：
1. Python 套件（Package）的概念
2. __init__.py 的作用
3. 模組匯入機制

為什麼需要這個檔案？
- Python 需要 __init__.py 來識別目錄為套件
- 可以控制套件的匯入行為
- 可以定義套件的公開介面

使用方式：
    # 匯入 PricePayload
    from models.price_schema import PricePayload
    
    # 或（如果 __init__.py 有匯出）
    from models import PricePayload
"""

# Makes `models` importable as a package
# 讓 models 目錄可以被當作 Python 套件匯入

# 注意：這個檔案目前是空的，只是為了讓 models 成為套件
# 如果需要，可以在這裡匯出常用的類別，例如：
# from .price_schema import PricePayload
# __all__ = ["PricePayload"]
