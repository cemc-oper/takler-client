package cmd

import (
	"fmt"

	"github.com/cemc-oper/takler-client/common"
	"github.com/spf13/cobra"
)

func newRecoveryCommand() *BaseCommand {
	var host, port string
	command := &cobra.Command{
		Use:   "recovery capabilities|inspect|resolve|confirm|cancel|operation",
		Short: "Reconcile a recovery session or cancel one controlled attempt",
		Args:  cobra.ExactArgs(1),
	}
	command.Flags().StringVar(&host, "host", "", "takler service host")
	command.Flags().StringVar(&port, "port", "", "takler service port")
	flags := []string{"cursor", "session", "revision", "operation", "item", "action", "proof", "manifest", "evidence", "instance", "path", "generation", "attempt", "reason"}
	for _, name := range flags {
		command.Flags().String(name, "", "recovery "+name)
	}
	command.RunE = func(cmd *cobra.Command, args []string) error {
		fields := map[string]string{}
		for _, name := range flags {
			if cmd.Flags().Changed(name) {
				fields[name], _ = cmd.Flags().GetString(name)
			}
		}
		request, err := common.NewRecoveryRequest(args[0], fields)
		if err != nil {
			return err
		}
		client, err := newClient(host, port)
		if err != nil {
			return err
		}
		reply, err := client.Recovery(cmd.Context(), request)
		if err != nil {
			return err
		}
		raw, err := common.EncodeRecoveryV1(reply, false)
		if err != nil {
			return common.NewExitError(common.ExitServerError, "invalid recovery response")
		}
		fmt.Fprintln(cmd.OutOrStdout(), string(raw))
		if flag := reply.Flag(); flag != 0 {
			return common.NewExitError(common.ExitCodeForErrorCode(flag), fmt.Sprintf("%s: %s", common.ErrorName(flag), reply["code"]))
		}
		return nil
	}
	return &BaseCommand{cmd: command}
}
