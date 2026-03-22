"""
Pipeline Orchestrator - Integração Completa Frontend → Backend

Conecta:
- Frontend (humanosdigitais-website)
- Backend (atti-media-server)
- TTS Engine (XTTS v2)
- Avatar Engine (LivePortrait)
- Viseme Sync (Lip sync)
- Fallback para texto se servidor offline
"""

import asyncio
import json
import logging
from typing import Optional, Dict, Any
from datetime import datetime
import aiohttp
import requests

logger = logging.getLogger(__name__)


class PipelineOrchestrator:
    """Orquestra pipeline completo de avatar falando"""
    
    def __init__(self, backend_url: str = "http://localhost:8000", timeout: int = 30):
        """
        Inicializa orquestrador
        
        Args:
            backend_url: URL do backend (atti-media-server)
            timeout: Timeout para requisições
        """
        self.backend_url = backend_url
        self.timeout = timeout
        self.session = None
        self.server_available = False
        
        logger.info(f"Pipeline Orchestrator inicializado - Backend: {backend_url}")
    
    async def initialize(self):
        """Inicializa sessão aiohttp e verifica disponibilidade do servidor"""
        self.session = aiohttp.ClientSession()
        await self.check_server_health()
    
    async def close(self):
        """Fecha sessão aiohttp"""
        if self.session:
            await self.session.close()
    
    # ========== VERIFICAÇÃO DE SERVIDOR ==========
    
    async def check_server_health(self) -> bool:
        """
        Verifica se servidor backend está disponível
        
        Returns:
            True se servidor está online, False caso contrário
        """
        try:
            async with self.session.get(
                f"{self.backend_url}/health",
                timeout=aiohttp.ClientTimeout(total=5)
            ) as response:
                self.server_available = response.status == 200
                logger.info(f"Server health: {self.server_available}")
                return self.server_available
        except Exception as e:
            logger.warning(f"Server health check failed: {e}")
            self.server_available = False
            return False
    
    # ========== PIPELINE PRINCIPAL ==========
    
    async def generate_avatar_video(
        self,
        text: str,
        avatar_id: str,
        voice_profile: str = "sofia_corporate",
        emotion: str = "neutral"
    ) -> Dict:
        """
        Pipeline completo: Texto → TTS → Visema → Animação → Vídeo
        
        Args:
            text: Texto para avatar falar
            avatar_id: ID do avatar (sofia, rafael, clara, etc)
            voice_profile: Perfil de voz
            emotion: Emoção (neutral, happy, sad, etc)
            
        Returns:
            Dict com vídeo, áudio, metadados
        """
        try:
            logger.info(f"Iniciando pipeline para {avatar_id}: '{text[:50]}...'")
            
            # Verificar disponibilidade do servidor
            if not self.server_available:
                await self.check_server_health()
            
            if not self.server_available:
                logger.warning("Servidor offline - retornando fallback de texto")
                return self.get_text_fallback(text, avatar_id)
            
            # 1. Chamar endpoint /api/avatar/speak
            payload = {
                "avatar_id": avatar_id,
                "voice_profile": voice_profile,
                "text": text,
                "emotion": emotion,
                "speed": 1.0
            }
            
            async with self.session.post(
                f"{self.backend_url}/api/avatar/speak",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=self.timeout)
            ) as response:
                if response.status != 200:
                    logger.error(f"Avatar speak failed: {response.status}")
                    return self.get_text_fallback(text, avatar_id)
                
                result = await response.json()
            
            # 2. Extrair dados do resultado
            audio_path = result.get("audio_path")
            video_path = result.get("video_path")
            duration = result.get("duration")
            
            logger.info(f"Pipeline concluído - Video: {video_path}, Duration: {duration}s")
            
            return {
                "status": "success",
                "avatar_id": avatar_id,
                "video_path": video_path,
                "audio_path": audio_path,
                "duration": duration,
                "text": text,
                "voice_profile": voice_profile,
                "emotion": emotion,
                "timestamp": datetime.now().isoformat(),
                "server_status": "online"
            }
        
        except asyncio.TimeoutError:
            logger.error("Pipeline timeout - retornando fallback")
            return self.get_text_fallback(text, avatar_id)
        except Exception as e:
            logger.error(f"Pipeline error: {e}")
            return self.get_text_fallback(text, avatar_id)
    
    # ========== ENDPOINTS INDIVIDUAIS ==========
    
    async def synthesize_speech(self, text: str, voice_profile: str) -> Dict:
        """Chama endpoint TTS"""
        try:
            payload = {"text": text, "voice_profile": voice_profile}
            async with self.session.post(
                f"{self.backend_url}/api/tts/synthesize",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=15)
            ) as response:
                return await response.json()
        except Exception as e:
            logger.error(f"TTS error: {e}")
            return {"status": "error", "message": str(e)}
    
    async def extract_visemes(self, audio_path: str) -> Dict:
        """Chama endpoint viseme extraction"""
        try:
            payload = {"audio_path": audio_path}
            async with self.session.post(
                f"{self.backend_url}/api/viseme/extract",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=15)
            ) as response:
                return await response.json()
        except Exception as e:
            logger.error(f"Viseme extraction error: {e}")
            return {"status": "error", "message": str(e)}
    
    async def generate_animation(self, audio_path: str, avatar_image: str) -> Dict:
        """Chama endpoint animation generation"""
        try:
            payload = {"audio_path": audio_path, "avatar_image": avatar_image}
            async with self.session.post(
                f"{self.backend_url}/api/avatar/animate",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=30)
            ) as response:
                return await response.json()
        except Exception as e:
            logger.error(f"Animation generation error: {e}")
            return {"status": "error", "message": str(e)}
    
    # ========== STREAMING ==========
    
    async def stream_audio(self, avatar_id: str, text: str, voice_profile: str):
        """
        Stream de áudio em tempo real
        
        Yields:
            Chunks de áudio
        """
        try:
            payload = {
                "avatar_id": avatar_id,
                "text": text,
                "voice_profile": voice_profile
            }
            
            async with self.session.post(
                f"{self.backend_url}/api/stream-audio",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=None)
            ) as response:
                async for chunk in response.content.iter_chunked(4096):
                    yield chunk
        
        except Exception as e:
            logger.error(f"Stream error: {e}")
    
    # ========== FALLBACK PARA TEXTO ==========
    
    def get_text_fallback(self, text: str, avatar_id: str) -> Dict:
        """
        Retorna fallback de texto quando servidor está offline
        
        Args:
            text: Texto original
            avatar_id: ID do avatar
            
        Returns:
            Dict com texto e metadados
        """
        return {
            "status": "fallback",
            "avatar_id": avatar_id,
            "text": text,
            "message": "Servidor offline - exibindo apenas texto",
            "timestamp": datetime.now().isoformat(),
            "server_status": "offline",
            "fallback_type": "text_only",
            "recommendation": "Verifique conexão com servidor ou tente novamente"
        }
    
    # ========== UTILITÁRIOS ==========
    
    async def get_available_voices(self) -> Dict:
        """Obtém lista de vozes disponíveis"""
        try:
            async with self.session.get(
                f"{self.backend_url}/api/voices",
                timeout=aiohttp.ClientTimeout(total=10)
            ) as response:
                return await response.json()
        except Exception as e:
            logger.error(f"Error fetching voices: {e}")
            return {"status": "error", "message": str(e)}
    
    async def get_available_avatars(self) -> Dict:
        """Obtém lista de avatares disponíveis"""
        try:
            async with self.session.get(
                f"{self.backend_url}/api/avatars",
                timeout=aiohttp.ClientTimeout(total=10)
            ) as response:
                return await response.json()
        except Exception as e:
            logger.error(f"Error fetching avatars: {e}")
            return {"status": "error", "message": str(e)}
    
    async def get_task_status(self, task_id: str) -> Dict:
        """Obtém status de tarefa assíncrona"""
        try:
            async with self.session.get(
                f"{self.backend_url}/api/task/{task_id}",
                timeout=aiohttp.ClientTimeout(total=10)
            ) as response:
                return await response.json()
        except Exception as e:
            logger.error(f"Error fetching task status: {e}")
            return {"status": "error", "message": str(e)}


# ========== INTEGRAÇÃO COM FRONTEND ==========

class FrontendIntegration:
    """Integração com frontend (humanosdigitais-website)"""
    
    def __init__(self, orchestrator: PipelineOrchestrator):
        """
        Inicializa integração com frontend
        
        Args:
            orchestrator: Instância de PipelineOrchestrator
        """
        self.orchestrator = orchestrator
    
    async def handle_avatar_click(self, avatar_id: str, text: str) -> Dict:
        """
        Manipula clique em avatar no frontend
        
        Args:
            avatar_id: ID do avatar clicado
            text: Texto para avatar falar
            
        Returns:
            Dict com resultado
        """
        logger.info(f"Avatar click: {avatar_id}")
        
        # Obter perfil de voz padrão para avatar
        voice_profile = self.get_voice_profile_for_avatar(avatar_id)
        
        # Gerar vídeo
        result = await self.orchestrator.generate_avatar_video(
            text=text,
            avatar_id=avatar_id,
            voice_profile=voice_profile
        )
        
        return result
    
    async def handle_voice_selection(self, avatar_id: str, voice_profile: str, text: str) -> Dict:
        """
        Manipula seleção de voz no frontend
        
        Args:
            avatar_id: ID do avatar
            voice_profile: Perfil de voz selecionado
            text: Texto para avatar falar
            
        Returns:
            Dict com resultado
        """
        logger.info(f"Voice selection: {avatar_id} - {voice_profile}")
        
        result = await self.orchestrator.generate_avatar_video(
            text=text,
            avatar_id=avatar_id,
            voice_profile=voice_profile
        )
        
        return result
    
    @staticmethod
    def get_voice_profile_for_avatar(avatar_id: str) -> str:
        """Retorna perfil de voz padrão para avatar"""
        voice_map = {
            "sofia": "sofia_corporate",
            "rafael": "rafael_tributario",
            "clara": "clara_health",
            "lucas": "lucas_education",
            "amanda": "amanda_hr",
            "fernanda": "fernanda_finance",
            "marina": "marina_marketing",
            "roberto": "roberto_operations",
            "luisa": "luisa_legal",
            "lais": "lais_tech",
            "paula": "paula_sustainability",
            "bruno": "bruno_sales",
            "giovana": "giovana_support",
            "marcos": "marcos_strategy",
            "carol": "carol_innovation",
            "english": "english_neutral"
        }
        return voice_map.get(avatar_id, "sofia_corporate")


# ========== EXEMPLO DE USO ==========

async def main():
    """Exemplo de uso"""
    orchestrator = PipelineOrchestrator()
    await orchestrator.initialize()
    
    try:
        # Gerar vídeo de avatar
        result = await orchestrator.generate_avatar_video(
            text="Olá, eu sou Sofia, sua assistente digital completa.",
            avatar_id="sofia",
            voice_profile="sofia_corporate"
        )
        
        print(json.dumps(result, indent=2, default=str))
    
    finally:
        await orchestrator.close()


if __name__ == "__main__":
    # asyncio.run(main())
    pass
