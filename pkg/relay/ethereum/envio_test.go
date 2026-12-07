package ethereum

import (
	"context"
	"errors"
	"slices"
	"testing"

	sdk "github.com/cosmos/cosmos-sdk/types"
	clienttypes "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	chantypes "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	gethtypes "github.com/ethereum/go-ethereum/core/types"
)

func TestTamanhoMaximoDoLote(t *testing.T) {
	update := sdk.Msg(&clienttypes.MsgUpdateClient{})
	recv := sdk.Msg(&chantypes.MsgRecvPacket{})
	msgs := []sdk.Msg{update, recv, recv, recv}

	for _, caso := range []struct{ porTx, esperado int }{
		{0, 4}, // sem limite
		{1, 2}, // o updateClient não conta
		{2, 3},
		{32, 4},
	} {
		if n := tamanhoMaximoDoLote(msgs, caso.porTx); n != caso.esperado {
			t.Errorf("porTx=%d: veio %d, esperado %d", caso.porTx, n, caso.esperado)
		}
	}
}

func TestLerLimitesDeEnvio(t *testing.T) {
	t.Setenv(envPacotesPorTx, "")
	t.Setenv(envTxEmVoo, "")
	limites, err := lerLimitesDeEnvio()
	if err != nil || limites != (limitesDeEnvio{pacotesPorTx: 0, txEmVoo: 1}) {
		t.Fatalf("padrão: %+v, %v", limites, err)
	}

	t.Setenv(envPacotesPorTx, "1")
	t.Setenv(envTxEmVoo, "32")
	limites, err = lerLimitesDeEnvio()
	if err != nil || limites != (limitesDeEnvio{pacotesPorTx: 1, txEmVoo: 32}) {
		t.Fatalf("configurado: %+v, %v", limites, err)
	}

	for _, invalido := range []string{"0", "-1", "abc"} {
		t.Setenv(envTxEmVoo, invalido)
		if _, err := lerLimitesDeEnvio(); err == nil {
			t.Errorf("%s=%q deveria dar erro", envTxEmVoo, invalido)
		}
	}
}

func TestJanelaDeEnvio(t *testing.T) {
	var confirmadas []uint64
	falha := errors.New("revertida")
	janela := janelaDeEnvio{
		limite: 3,
		confirmar: func(_ context.Context, p txPendente) error {
			confirmadas = append(confirmadas, p.tx.Nonce())
			if p.tx.Nonce() == 7 {
				return falha
			}
			return nil
		},
	}
	enviar := func(nonce uint64, dependem bool) error {
		tx := gethtypes.NewTx(&gethtypes.LegacyTx{Nonce: nonce})
		return janela.adicionar(context.Background(), txPendente{tx: tx}, dependem)
	}

	if janela.proximoNonce() != nil {
		t.Fatal("janela vazia não fixa nonce")
	}

	// uma transação de que as próximas dependem é confirmada na hora
	if err := enviar(1, true); err != nil || !slices.Equal(confirmadas, []uint64{1}) {
		t.Fatalf("dependência: %v, %v", confirmadas, err)
	}

	// as demais acumulam até encher a janela
	for _, nonce := range []uint64{2, 3} {
		if err := enviar(nonce, false); err != nil {
			t.Fatal(err)
		}
	}
	if n := janela.proximoNonce(); n == nil || *n != 4 || len(confirmadas) != 1 {
		t.Fatalf("em voo: nonce %v, confirmadas %v", n, confirmadas)
	}
	if err := enviar(4, false); err != nil || !slices.Equal(confirmadas, []uint64{1, 2, 3, 4}) {
		t.Fatalf("janela cheia: %v, %v", confirmadas, err)
	}

	// uma falha não impede de esperar as que já saíram depois dela
	_ = enviar(7, false)
	_ = enviar(8, false)
	if err := janela.esvaziar(context.Background()); !errors.Is(err, falha) {
		t.Fatalf("erro esperado, veio %v", err)
	}
	if !slices.Equal(confirmadas, []uint64{1, 2, 3, 4, 7, 8}) || janela.proximoNonce() != nil {
		t.Fatalf("depois da falha: %v", confirmadas)
	}
}
