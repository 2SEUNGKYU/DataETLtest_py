import subprocess
import sys
from pathlib import Path

# 실행할 step 파일들 (네 프로젝트 파일명 기준)
# STEPS = [
#     "step0_cleanup.py",
#     "step1_sms_merged.py",
#     "step2_sms_cleaned.py",
#     "step3_noon_mapping.py",
#     "step4_noon_mapping_viz.py",
#     "step5_noon_mapping_6months.py",
#     "step6_env_mapping.py",
#     "step7_env_mapping_iqr.py",
#     "step7b_eda_png.py",
#     "step8_db_route_combined.py",
# ]


STEPS = [
    "step0_cleanup_Voume_Remove.py",
    "step1_sms_merged.py",
    "step2_noon_mapping.py",
    "step3_env_mapping.py",
    "step4_env_mapping_iqr.py",
    "step5_db_route_combined.py",
]

def main():
    src_dir = Path(__file__).parent

    for f in STEPS:
        p = src_dir / f
        if not p.exists():
            print(f"❌ 파일 없음: {p}")
            sys.exit(1)

        print("\n" + "=" * 80)
        print(f"▶ RUN: {p.name}")
        print("=" * 80)

        # 현재 venv의 python으로 실행
        r = subprocess.run([sys.executable, str(p)], cwd=str(src_dir))

        if r.returncode != 0:
            print(f"\n❌ FAIL: {p.name} (exit={r.returncode})")
            sys.exit(r.returncode)

    print("\n✅ ALL STEPS DONE")

if __name__ == "__main__":
    main()