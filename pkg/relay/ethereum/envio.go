/*
Limites de envio das transações, lidos do ambiente do relayer.

  - RELAYER_PAGAMENTOS_POR_TX: quantas Msgs de pacote (recvPacket,
    acknowledgement, timeout) cabem numa transação. 1 = uma por transação, sem
    Multicall3; 0 ou ausente = quantas couberem (tamanho e gas).
  - RELAYER_TX_EM_VOO: quantas transações podem estar enviadas e ainda sem
    recibo. Ausente = 1, ou seja, espera o recibo antes de enviar a próxima.

Com mais de uma em voo os nonces são numerados em sequência pelo relayer. Uma
transação com Msg que não é de pacote (o updateClient, o handshake) é sempre
confirmada antes da próxima, porque a estimativa de gas das seguintes depende
do estado que ela grava.
*/
package ethereum

import (
	"context"
	"fmt"
	"os"
	"strconv"

	sdk "github.com/cosmos/cosmos-sdk/types"
	chantypes "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	gethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/hyperledger-labs/yui-relayer/log"
)

const (
	envPacotesPorTx = "RELAYER_PAGAMENTOS_POR_TX"
	envTxEmVoo      = "RELAYER_TX_EM_VOO"
)

type limitesDeEnvio struct {
	pacotesPorTx int // 0 = sem limite
	txEmVoo      int // no mínimo 1
}

func lerLimitesDeEnvio() (limitesDeEnvio, error) {
	porTx, err := lerInteiroDoAmbiente(envPacotesPorTx, 0, 0)
	if err != nil {
		return limitesDeEnvio{}, err
	}
	emVoo, err := lerInteiroDoAmbiente(envTxEmVoo, 1, 1)
	if err != nil {
		return limitesDeEnvio{}, err
	}
	return limitesDeEnvio{pacotesPorTx: porTx, txEmVoo: emVoo}, nil
}

// lerInteiroDoAmbiente devolve o padrão se a variável estiver vazia e erro se
// ela não for um inteiro maior ou igual ao mínimo.
func lerInteiroDoAmbiente(nome string, padrao, minimo int) (int, error) {
	texto := os.Getenv(nome)
	if texto == "" {
		return padrao, nil
	}
	valor, err := strconv.Atoi(texto)
	if err != nil || valor < minimo {
		return 0, fmt.Errorf("%s deve ser um inteiro >= %d, veio %q", nome, minimo, texto)
	}
	return valor, nil
}

func ehMsgDePacote(msg sdk.Msg) bool {
	switch msg.(type) {
	case *chantypes.MsgRecvPacket, *chantypes.MsgAcknowledgement, *chantypes.MsgTimeout:
		return true
	default:
		return false
	}
}

func temMsgForaDePacote(msgs []sdk.Msg) bool {
	for _, msg := range msgs {
		if !ehMsgDePacote(msg) {
			return true
		}
	}
	return false
}

// tamanhoMaximoDoLote devolve quantas das Msgs, a partir da primeira, podem ir
// juntas sem passar do limite de Msgs de pacote. As outras Msgs não contam.
func tamanhoMaximoDoLote(msgs []sdk.Msg, pacotesPorTx int) int {
	if pacotesPorTx <= 0 {
		return len(msgs)
	}
	pacotes := 0
	for i, msg := range msgs {
		if !ehMsgDePacote(msg) {
			continue
		}
		if pacotes == pacotesPorTx {
			return i
		}
		pacotes++
	}
	return len(msgs)
}

// txPendente é uma transação já enviada, com as Msgs que ela leva
// (msgs[from:from+count]).
type txPendente struct {
	tx    *gethtypes.Transaction
	from  int
	count int
	// semEstimativa: gas limit fixo (gasPorMsg), sem eth_estimateGas
	semEstimativa bool
	logger        *log.RelayLogger
}

// janelaDeEnvio guarda as transações enviadas e ainda sem recibo.
type janelaDeEnvio struct {
	limite    int
	confirmar func(context.Context, txPendente) error
	pendentes []txPendente
}

// proximoNonce devolve o nonce seguinte ao da última transação em voo, ou nil
// se não há nenhuma (aí vale o nonce que a chain informar).
func (j *janelaDeEnvio) proximoNonce() *uint64 {
	if len(j.pendentes) == 0 {
		return nil
	}
	nonce := j.pendentes[len(j.pendentes)-1].tx.Nonce() + 1
	return &nonce
}

// adicionar registra uma transação enviada e espera os recibos se a janela
// encheu ou se as próximas dependem dela.
func (j *janelaDeEnvio) adicionar(ctx context.Context, p txPendente, proximasDependem bool) error {
	j.pendentes = append(j.pendentes, p)
	if proximasDependem || len(j.pendentes) >= j.limite {
		return j.esvaziar(ctx)
	}
	return nil
}

// esvaziar espera o recibo de todas as transações em voo, mesmo que alguma
// falhe, e devolve o primeiro erro.
func (j *janelaDeEnvio) esvaziar(ctx context.Context) error {
	var primeiro error
	for _, p := range j.pendentes {
		if err := j.confirmar(ctx, p); err != nil && primeiro == nil {
			primeiro = err
		}
	}
	j.pendentes = nil
	return primeiro
}
