import importlib
from pathlib import Path

STEPS = [
    "step0_cleanup_Voume_Remove",
    "step1_sms_merged",
    "step2_noon_mapping",
    "step3_env_mapping",
    "step4_env_mapping_iqr",
    "step5_db_route_combined",
]

def main():
    src_dir = Path.cwd()

    for module_name in STEPS:
        print("\n" + "=" * 80)
        print(f"▶ RUN: {module_name}.py")
        print("=" * 80)

        try:
            mod = importlib.import_module(module_name)

            if not hasattr(mod, "main"):
                raise RuntimeError(f"{module_name}.py 에 main() 함수가 없습니다.")

            mod.main()

        except Exception as e:
            raise RuntimeError(f"FAIL: {module_name}.py / {e}") from e

    print("\n✅ ALL STEPS DONE")

if __name__ == "__main__":
    main()