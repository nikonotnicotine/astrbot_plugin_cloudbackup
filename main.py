import asyncio
import os
import glob
import traceback
import zipfile
from datetime import datetime
from astrbot.api.event import filter, AstrMessageEvent
from astrbot.api.star import Context, Star, register
from astrbot.api import logger

try:
    import boto3
    from botocore.client import Config
    HAS_BOTO3 = True
except ImportError:
    HAS_BOTO3 = False

@register("autobackup", "nikonotnicotine", "定时自动备份及缤纷云上传插件", "1.2.2")
class AutoBackupPlugin(Star):
    def __init__(self, context: Context, config: dict):
        super().__init__(context)
        self.config = config
        self.task = None
        self.last_backup_date = None

    async def initialize(self):
        """插件初始化时启动定时任务"""
        logger.info("自动备份插件已加载，正在启动定时器...")
        if self.config.get("enable_s3_upload") and not HAS_BOTO3:
            logger.warning("⚠️ 你开启了云端上传功能，但未安装 boto3 库。请在终端执行: pip install boto3")
            
        self.task = asyncio.create_task(self.schedule_task())

    async def schedule_task(self):
        """后台定时轮询任务"""
        while True:
            try:
                now = datetime.now()
                target_hour = self.config.get("backup_hour", 4)
                target_minute = self.config.get("backup_minute", 0)
                interval_days = self.config.get("backup_interval_days", 1)

                if now.hour == target_hour and now.minute == target_minute:
                    if self.last_backup_date is None or (now.date() - self.last_backup_date).days >= interval_days:
                        logger.info("⏰ 达到设定的备份时间，开始自动备份...")
                        await self.do_backup()
                        self.last_backup_date = now.date()
                    
                    # 避免在同一分钟内触发多次，休眠 61 秒
                    await asyncio.sleep(61)
                
                # 每 30 秒检查一次时间
                await asyncio.sleep(30)
            except Exception as e:
                logger.error(f"定时备份任务异常: {e}\n{traceback.format_exc()}")
                await asyncio.sleep(60)

    def _pack_data_exclude_backup(self, temp_archive_file: str, data_dir: str, backup_dir: str):
        """同步执行的打包逻辑，智能排除 backup_dir 防止套娃"""
        abs_exclude = os.path.abspath(backup_dir)
        abs_temp_archive = os.path.abspath(temp_archive_file)
        
        with zipfile.ZipFile(temp_archive_file, 'w', zipfile.ZIP_DEFLATED) as zf:
            for root, dirs, files in os.walk(data_dir):
                # 核心：过滤掉备份目录，防止 os.walk 深入遍历导致套娃
                dirs[:] = [d for d in dirs if not os.path.abspath(os.path.join(root, d)).startswith(abs_exclude)]
                
                for file in files:
                    file_path = os.path.join(root, file)
                    abs_file_path = os.path.abspath(file_path)
                    
                    # 双重保险：排除备份目录的文件，同时排除正在生成的临时压缩包自身
                    if not abs_file_path.startswith(abs_exclude) and abs_file_path != abs_temp_archive:
                        zf.write(file_path, arcname=file_path)

    async def do_backup(self):
        """执行备份及上传操作"""
        data_dir = "data" 
        backup_dir = self.config.get("backup_path", "data/backups")
        
        if not os.path.exists(backup_dir):
            os.makedirs(backup_dir)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        temp_archive_base = f"auto_backup_{timestamp}"
        temp_archive_file = f"{temp_archive_base}.zip"
        final_archive_path = os.path.join(backup_dir, temp_archive_file)

        try:
            logger.info("📦 开始执行本地数据打包(已开启防套娃机制)，此过程可能需要 30-60 秒...")
            
            # 使用全新的防套娃打包逻辑
            await asyncio.to_thread(self._pack_data_exclude_backup, temp_archive_file, data_dir, backup_dir)
            
            if os.path.exists(temp_archive_file):
                # 因为 Python 的 shutil.move 在跨盘符时可能会有坑，这里换回通用的文件移动方式
                import shutil
                shutil.move(temp_archive_file, final_archive_path)
                
            logger.info(f"✅ 自动备份完成！文件保存至: {final_archive_path}")
            
            # 清理旧的本地备份
            self.clean_old_backups(backup_dir)
            
            # 检查是否开启云端上传
            if self.config.get("enable_s3_upload"):
                upload_success = await self.upload_to_cloud(final_archive_path, temp_archive_file)
                
                # 如果开启了上传成功后删除本地备份的开关
                if upload_success and self.config.get("delete_local_after_upload", False):
                    try:
                        if os.path.exists(final_archive_path):
                            os.remove(final_archive_path)
                            logger.info(f"🗑️ 云端上传成功，已根据配置删除本地备份: {final_archive_path}")
                    except Exception as e:
                        logger.error(f"⚠️ 删除本地备份失败: {e}\n{traceback.format_exc()}")
            
        except Exception as e:
            logger.error(f"❌ 自动备份过程失败: {e}\n{traceback.format_exc()}")
            if os.path.exists(temp_archive_file):
                os.remove(temp_archive_file)

    def clean_old_backups(self, backup_dir: str):
        """清理过期的旧备份文件 (本地)"""
        max_backups = self.config.get("max_backups", 7)
        if max_backups <= 0:
            return

        search_pattern = os.path.join(backup_dir, "auto_backup_*.zip")
        files = glob.glob(search_pattern)
        files.sort(key=os.path.getmtime)
        
        if len(files) > max_backups:
            files_to_delete = files[:-max_backups]
            for f in files_to_delete:
                try:
                    os.remove(f)
                    logger.info(f"🗑️ 已清理超期的本地旧备份: {f}")
                except Exception as e:
                    logger.error(f"⚠️ 清理旧备份失败: {f}, 错误: {e}\n{traceback.format_exc()}")

    async def upload_to_cloud(self, file_path: str, file_name: str) -> bool:
        """上传到缤纷云 (S3) 并清理云端旧备份，返回是否上传成功"""
        if not HAS_BOTO3:
            logger.error("❌ 无法上传到缤纷云：未安装 boto3 库，请执行 'pip install boto3'")
            return False
            
        endpoint = self.config.get("s3_endpoint")
        ak = self.config.get("s3_access_key")
        sk = self.config.get("s3_secret_key")
        bucket = self.config.get("s3_bucket")
        max_cloud = self.config.get("max_cloud_backups", 7)

        if not all([endpoint, ak, sk, bucket]):
            logger.error("❌ 无法上传到缤纷云：配置项未填写完整 (Endpoint, AK, SK, Bucket 均需填写)")
            return False

        logger.info(f"☁️ 正在将备份上传至缤纷云: {bucket}/{file_name} ...")
        try:
            # 放到独立线程执行上传和清理，防止阻塞机器人主线程
            await asyncio.to_thread(self._s3_upload_and_clean_sync, endpoint, ak, sk, bucket, file_path, file_name, max_cloud)
            logger.info("✅ 成功上传至缤纷云，并执行了云端旧备份清理逻辑！")
            return True
        except Exception as e:
            logger.error(f"❌ 缤纷云上传过程失败: {e}\n{traceback.format_exc()}")
            return False

    def _s3_upload_and_clean_sync(self, endpoint, ak, sk, bucket, file_path, object_name, max_cloud):
        """同步的S3上传与清理逻辑"""
        s3_client = boto3.client(
            's3',
            endpoint_url=endpoint,
            aws_access_key_id=ak,
            aws_secret_access_key=sk,
            region_name='cn-east-1',
            config=Config(s3={'addressing_style': 'virtual'}, signature_version='s3v4')
        )
        
        # 1. 上传新文件
        s3_client.upload_file(file_path, bucket, object_name)
        
        # 2. 清理旧文件
        if max_cloud <= 0:
            return
            
        try:
            response = s3_client.list_objects_v2(Bucket=bucket, Prefix="auto_backup_")
            if 'Contents' in response:
                objects = response['Contents']
                # 按最后修改时间排序（从旧到新）
                objects.sort(key=lambda x: x['LastModified'])
                
                # 如果云端文件数量超过限制，删除最旧的
                if len(objects) > max_cloud:
                    objects_to_delete = objects[:-max_cloud]
                    for obj in objects_to_delete:
                        try:
                            s3_client.delete_object(Bucket=bucket, Key=obj['Key'])
                            logger.info(f"🗑️ 已清理云端旧备份: {obj['Key']}")
                        except Exception as e:
                            logger.error(f"⚠️ 云端清理单个文件失败: {obj['Key']} - {e}")
        except Exception as e:
            logger.error(f"⚠️ 获取云端文件列表失败，已跳过云端清理环节: {e}")

    @filter.command("dobackup")
    async def manual_backup(self, event: AstrMessageEvent):
        """手动触发备份 (仅限管理员使用)"""
        yield event.plain_result("正在开始手动备份(若开启了云上传也会执行)，这可能需要一段时间，请稍后...")
        await self.do_backup()
        self.last_backup_date = datetime.now().date()
        yield event.plain_result("手动备份流程已结束！请查看控制台日志了解详细结果。")

    async def terminate(self):
        """插件卸载时取消后台任务，防止内存泄漏"""
        if self.task:
            self.task.cancel()
            logger.info("自动备份定时任务已取消。")