import os
import sys
import shutil

# 导入 PyInstaller 的程序化调用接口
try:
    import PyInstaller.__main__
except ImportError:
    print("❌ 未安装 PyInstaller，正在尝试自动安装...")
    os.system(f"{sys.executable} -m pip install pyinstaller")
    import PyInstaller.__main__

# 获取项目根目录，确保运行路径正确
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE_DIR)

print("=======================================")
print("🚀 开始自动打包 pan-cleaner 程序...")
print("=======================================")

# 清理历史的构建缓存 (防止出现莫名其妙的打包错误)
# 注意：不删 dist/ —— exe 运行时把 .env、data/（token、索引、计划）存在 exe 旁边，
# 整个删掉会连授权和数据一起丢；旧的 dist/pan-cleaner.exe 由 PyInstaller --noconfirm 覆盖。
for folder in ['build']:
    folder_path = os.path.join(BASE_DIR, folder)
    if os.path.exists(folder_path):
        print(f"🧹 正在清理历史缓存: {folder}/")
        shutil.rmtree(folder_path)

# 执行 PyInstaller 打包指令
PyInstaller.__main__.run([
    'src/main.py',          # 指定你的主入口文件
    '--onefile',            # 打包成单文件 exe
    '--name=pan-cleaner',   # 指定最终生成的 exe 名字
    '--clean',              # 每次打包前清理 PyInstaller 缓存
    '--noconfirm',          # 覆盖输出目录而不提示确认
])

print("\n=======================================")
print("🎉 打包大功告成！")
print(f"📁 你的可执行文件在: {os.path.join(BASE_DIR, 'dist', 'pan-cleaner.exe')}")
print("=======================================")
